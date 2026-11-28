"""The backup side: copies (newer versions only, tombstones, owners, check times) and the
rules for when to take a job over."""

import copy
import random
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from deferd.cluster.member import UNKNOWN_INCARNATION
from deferd.cluster.membership import MemberState
from deferd.jobs.job import Job, JobState
from deferd.replication.backup import (
    DELETE,
    TAKE_OVER,
    UPDATE,
    WAIT,
    BackupStore,
    Copy,
    answers,
    decide,
    lease_end,
)
from deferd.replication.messages import StatusReply
from deferd.testing import FakeClock
from tests.replication.harness import make_job

DELAY = timedelta(seconds=30)
GRACE = timedelta(seconds=5)
A = ("a", uuid4())
B = ("b", uuid4())


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def store(clock: FakeClock) -> BackupStore:
    return BackupStore(clock, DELAY, GRACE, timedelta(minutes=10))


@pytest.fixture
def job(clock: FakeClock) -> Job:
    return make_job(clock.now(), random.Random(1), delay=timedelta(minutes=5))


def advanced(job: Job, to: JobState, clock: FakeClock) -> Job:
    nxt = copy.copy(job)
    nxt.transition(to, now=clock.now())
    return nxt


# Copies


def test_store_keeps_a_copy(store: BackupStore, job: Job) -> None:
    assert store.apply(A, job, store=True) == "stored"
    held = store.get(job.id)
    assert held is not None and held.owner == A
    assert store.jobs_by_owner() == {"a": [job.id]}
    assert held.check_at == job.due_at + DELAY


def test_a_duplicate_is_ignored(store: BackupStore, job: Job) -> None:
    store.apply(A, job, store=True)
    held = store.get(job.id)
    assert held is not None
    stamp = held.stamp
    assert store.apply(A, copy.copy(job), store=True) == "duplicate"
    assert held.stamp == stamp


def test_a_reordered_older_version_is_ignored(
    store: BackupStore, job: Job, clock: FakeClock
) -> None:
    running = advanced(job, JobState.RUNNING, clock)
    assert store.apply(A, running, store=False) == "stored"  # STARTED arrived before STORE
    assert store.apply(A, job, store=True) == "stale"  # the late STORE
    held = store.get(job.id)
    assert held is not None and held.job.state == JobState.RUNNING


def test_a_newer_version_replaces_the_copy_and_moves_the_check(
    store: BackupStore, job: Job, clock: FakeClock
) -> None:
    store.apply(A, job, store=True)
    running = advanced(job, JobState.RUNNING, clock)
    lease = lease_end(running)
    assert store.apply(A, running, store=False, lease_until=lease) == "updated"
    held = store.get(job.id)
    assert held is not None and held.job.version == running.version
    assert held.check_at == lease + DELAY


def test_completed_deletes_and_blocks_late_updates(
    store: BackupStore, job: Job, clock: FakeClock
) -> None:
    store.apply(A, job, store=True)
    running = advanced(job, JobState.RUNNING, clock)
    store.complete("a", job.id)
    assert store.get(job.id) is None
    assert store.jobs_by_owner() == {}
    # Late, reordered or duplicated messages can't bring it back.
    assert store.apply(A, running, store=False) == "gone"
    assert store.apply(A, job, store=True) == "gone"
    assert store.get(job.id) is None


def test_completed_for_an_unknown_job_is_remembered(store: BackupStore, job: Job) -> None:
    store.complete("a", job.id)
    assert len(store) == 0
    assert store.apply(A, job, store=True) == "gone"


def test_tombstones_expire(store: BackupStore, job: Job, clock: FakeClock) -> None:
    store.complete("a", job.id)
    assert store.is_gone(job.id)
    clock._now += timedelta(minutes=11)
    assert not store.is_gone(job.id)


def test_a_final_snapshot_removes_the_copy(store: BackupStore, job: Job, clock: FakeClock) -> None:
    store.apply(A, job, store=True)
    done = advanced(advanced(job, JobState.RUNNING, clock), JobState.SUCCEEDED, clock)
    assert store.apply(A, done, store=False) == "removed"
    assert store.get(job.id) is None


def test_updates_from_another_member_are_ignored(
    store: BackupStore, job: Job, clock: FakeClock
) -> None:
    store.apply(A, job, store=True)
    running = advanced(job, JobState.RUNNING, clock)
    assert store.apply(B, running, store=False) == "foreign"
    store.complete("b", job.id)
    assert store.get(job.id) is not None


def test_a_store_from_a_new_owner_moves_the_copy(store: BackupStore, job: Job) -> None:
    store.apply(A, job, store=True)
    taken = copy.copy(job)
    taken.version += 1
    assert store.apply(B, taken, store=True) == "updated"
    held = store.get(job.id)
    assert held is not None and held.owner == B
    assert store.jobs_by_owner() == {"b": [job.id]}
    older = copy.copy(job)
    older.version -= 1
    assert store.apply(A, older, store=True) == "stale"


def test_check_times_come_due_in_order_and_never_too_soon(
    store: BackupStore, clock: FakeClock
) -> None:
    rng = random.Random(2)
    now = clock.now()
    late = make_job(now, rng, delay=timedelta(minutes=10))
    soon = make_job(now, rng, delay=timedelta(minutes=1))
    overdue = make_job(now, rng, delay=-timedelta(minutes=5))
    for j in (late, soon, overdue):
        store.apply(A, j, store=True)
    assert store.next_check() == now + GRACE  # overdue, but not sooner than the grace
    assert [c.job.id for c in store.pop_due(now + GRACE)] == [overdue.id]
    assert store.pop_due(now + GRACE) == []
    assert store.next_check() == soon.due_at + DELAY
    assert [c.job.id for c in store.pop_due(late.due_at + DELAY)] == [soon.id, late.id]
    assert store.next_check() is None


def test_rescheduling_replaces_the_old_check(store: BackupStore, job: Job) -> None:
    store.apply(A, job, store=True)
    held = store.get(job.id)
    assert held is not None
    later = job.due_at + timedelta(hours=1)
    store.reschedule(held, later)
    assert store.pop_due(job.due_at + DELAY) == []
    assert store.next_check() == later


def test_take_owner_can_spare_one_incarnation(store: BackupStore, clock: FakeClock) -> None:
    rng = random.Random(3)
    old_inc, new_inc = uuid4(), uuid4()
    old, new, other = (make_job(clock.now(), rng) for _ in range(3))
    store.apply(("a", old_inc), old, store=True)
    store.apply(("a", new_inc), new, store=True)
    store.apply(B, other, store=True)
    assert [c.job.id for c in store.take_owner("a", except_incarnation=new_inc)] == [old.id]
    assert store.is_gone(old.id)
    assert {c.job.id for c in store.take_owner("a")} == {new.id}
    assert store.jobs_by_owner() == {"b": [other.id]}


def test_expected_by(job: Job, clock: FakeClock) -> None:
    assert Copy(job, A).expected_by() == job.due_at
    running = advanced(job, JobState.RUNNING, clock)
    assert Copy(running, A).expected_by() == running.updated_at + running.timeout
    explicit = clock.now() + timedelta(hours=1)
    assert Copy(running, A, lease_until=explicit).expected_by() == explicit


def test_a_removed_copy_comes_back_only_with_a_newer_version(store: BackupStore, job: Job) -> None:
    store.apply(A, job, store=True)
    store.remove(job.id)  # e.g. another member took it over
    assert store.apply(A, copy.copy(job), store=True) == "gone"  # a late duplicate
    taken = copy.copy(job)
    taken.version += 1  # the new owner's STORE
    assert store.apply(B, taken, store=True) == "stored"


def test_a_completed_job_never_comes_back(store: BackupStore, job: Job) -> None:
    store.complete("a", job.id)
    later = copy.copy(job)
    later.version += 5
    assert store.apply(B, later, store=True) == "gone"


def test_discard_drops_only_what_that_store_placed(store: BackupStore, job: Job) -> None:
    first, second = uuid4(), uuid4()
    store.apply(A, job, store=True, store_id=first)
    store.discard("b", first, [job.id])  # not the owner
    store.discard("a", second, [job.id])  # another STORE
    assert store.get(job.id) is not None
    store.discard("a", first, [job.id])
    assert store.get(job.id) is None
    assert not store.is_gone(job.id)  # a later STORE may place it here again
    store.apply(A, job, store=True, store_id=second)
    store.discard("a", first, [job.id])  # a late DISCARD of the first STORE
    assert store.get(job.id) is not None


def test_a_repeated_store_takes_over_the_store_id(store: BackupStore, job: Job) -> None:
    first, second = uuid4(), uuid4()
    store.apply(A, job, store=True, store_id=first)
    assert store.apply(A, copy.copy(job), store=True, store_id=second) == "duplicate"
    store.discard("a", first, [job.id])
    assert store.get(job.id) is not None


# Deciding when to take over

NOW = datetime(2030, 1, 1, tzinfo=UTC)
TIMEOUT = timedelta(minutes=2)
INC = uuid4()


def run(
    answer: str | None,
    answer_incarnation=INC,
    state: MemberState | None = MemberState.ALIVE,
    owner_inc=INC,
    no_reply_since: datetime | None = None,
):
    return decide(answer, answer_incarnation, INC, state, owner_inc, NOW, no_reply_since, TIMEOUT)


def test_completed_or_released_deletes_the_copy() -> None:
    assert run("completed")[0] == DELETE
    assert run("released")[0] == DELETE


def test_running_waits_and_pending_updates() -> None:
    assert run("running")[0] == WAIT
    assert run("pending")[0] == UPDATE


def test_unknown_from_a_new_incarnation_means_it_restarted() -> None:
    decision, reason, _ = run("unknown", answer_incarnation=uuid4())
    assert (decision, reason) == (TAKE_OVER, "owner restarted")


def test_unknown_from_the_same_incarnation_means_it_lost_the_job() -> None:
    decision, reason, _ = run("unknown")
    assert (decision, reason) == (TAKE_OVER, "owner lost the job")


@pytest.mark.parametrize("state", [MemberState.DEAD, MemberState.LEFT, None])
def test_no_reply_from_a_gone_owner_takes_over(state: MemberState | None) -> None:
    assert run(None, state=state)[0] == TAKE_OVER


def test_no_reply_from_a_restarted_owner_takes_over() -> None:
    assert run(None, owner_inc=uuid4())[0] == TAKE_OVER


def test_a_placeholder_incarnation_is_not_a_restart() -> None:
    assert run(None, owner_inc=UNKNOWN_INCARNATION)[0] == WAIT


@pytest.mark.parametrize("state", [MemberState.ALIVE, MemberState.SUSPECT, MemberState.LEAVING])
def test_no_reply_from_a_live_owner_waits_up_to_the_timeout(state: MemberState) -> None:
    decision, _, give_up_at = run(None, state=state)
    assert decision == WAIT and give_up_at == NOW + TIMEOUT
    later = run(None, state=state, no_reply_since=NOW - TIMEOUT + timedelta(seconds=1))
    assert later[0] == WAIT
    assert run(None, state=state, no_reply_since=NOW - TIMEOUT)[0] == TAKE_OVER


def test_answers_reads_every_row() -> None:
    rng = random.Random(1)
    pending = make_job(NOW, rng)
    running = make_job(NOW, rng)
    running.state = JobState.RUNNING
    done, released, unknown, missing = uuid4(), uuid4(), uuid4(), uuid4()
    reply = StatusReply(INC, [pending, running], [done], [released], [unknown])
    rows = answers(reply)
    assert rows[pending.id] == ("pending", pending)
    assert rows[running.id] == ("running", running)
    assert rows[done] == ("completed", None)
    assert rows[released] == ("released", None)
    assert rows[unknown] == ("unknown", None)
    assert missing not in rows
