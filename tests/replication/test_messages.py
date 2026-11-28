"""Replication messages on the wire, size-aware batching, and the no-cluster fallback."""

import random
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest

from deferd.cluster.network import wire
from deferd.cluster.network.wire import Envelope, Message
from deferd.engine.engine import NoCopies
from deferd.errors import DurabilityNotSatisfied
from deferd.jobs.durability import Durability
from deferd.jobs.job import Job, JobState
from deferd.replication.messages import (
    Ack,
    Completed,
    Discard,
    Handoff,
    ReleaseBackup,
    Retry,
    Started,
    StatusQuery,
    StatusReply,
    Store,
    Takeover,
    batches,
    job_bytes,
)
from tests.replication.harness import make_job

NOW = datetime(2030, 1, 1, tzinfo=UTC)


def job(**fields: Any) -> Job:
    return make_job(NOW, random.Random(5), **fields)


def samples() -> list[Message]:
    pending = job()
    running = job()
    running.state = JobState.RUNNING
    return [
        Store([pending], uuid4()),
        Discard([pending.id], uuid4()),
        Started([running], [NOW + timedelta(seconds=10)]),
        Retry([pending]),
        Completed([pending.id], [3], ["succeeded"]),
        StatusQuery([pending.id, uuid4()]),
        StatusReply(uuid4(), [pending], [uuid4()], [uuid4()], [uuid4()]),
        ReleaseBackup([pending.id]),
        Takeover([pending.id], [4]),
        Handoff([pending, running]),
        Ack(ok=False, reason="leaving"),
    ]


def test_every_message_is_registered_under_replication() -> None:
    names = {type(m).type for m in samples()}
    assert len(names) == 11
    for name in names:
        assert name.startswith("replication.")
        assert name in wire.MESSAGES


@pytest.mark.parametrize("msg", samples(), ids=lambda m: m.type)
def test_messages_round_trip_through_the_wire(msg: Message) -> None:
    env = Envelope(msg.type, uuid4(), None, "a", uuid4(), wire.to_body(msg))
    got = wire.decode(wire.encode(env)[4:])
    assert wire.from_body(got.type, got.body) == msg


def test_batches_respect_the_count() -> None:
    assert list(batches(range(5), lambda _: 1, max_count=2, budget=100)) == [[0, 1], [2, 3], [4]]


def test_batches_respect_the_byte_budget() -> None:
    out = list(batches([40, 40, 40, 10, 90], lambda s: s, max_count=100, budget=100))
    assert out == [[40, 40], [40, 10], [90]]


def test_an_item_bigger_than_the_budget_goes_alone() -> None:
    out = list(batches([10, 500, 10], lambda s: s, max_count=10, budget=100))
    assert out == [[10], [500], [10]]


def test_no_items_no_batches() -> None:
    assert list(batches([], lambda _: 1, max_count=3)) == []


def test_job_bytes_grows_with_the_payload() -> None:
    small = job()
    big = job()
    big.payload = {"x": "y" * 10_000}
    assert job_bytes(big) - job_bytes(small) > 9_000


async def test_without_a_cluster_only_memory_jobs_are_accepted() -> None:
    copies = NoCopies()
    await copies.on_new(job(durability=Durability.MEMORY))
    with pytest.raises(DurabilityNotSatisfied, match="memory"):
        await copies.on_new(job())
