import random
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from deferd.errors import ConfigurationError, PayloadNotSerializable
from deferd.jobs.durability import Durability, Persist, check_supported
from deferd.jobs.payload import decode_payload, encode_payload, validate_payload
from deferd.jobs.retry import Backoff, is_expired, next_retry_at
from tests.helpers import T0, make_job

# Durability


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("memory", Durability.MEMORY),
        ("REPLICATED", Durability.REPLICATED),
        ("Persisted", Durability.PERSISTED),
        ("durable", Durability.DURABLE),
    ],
)
def test_parse_preset_names_in_any_case(name: str, expected: Durability) -> None:
    assert Durability.parse(name) == expected


def test_parse_passes_a_durability_through() -> None:
    d = Durability(replicas=1, persist=Persist.SYNC)
    assert Durability.parse(d) is d


def test_parse_unknown_lists_the_valid_names() -> None:
    with pytest.raises(ConfigurationError) as e:
        Durability.parse("forever")
    for name in ("memory", "replicated", "persisted", "durable"):
        assert name in str(e.value)


def test_encode_and_decode_round_trip() -> None:
    assert Durability.DURABLE.encode() == "replicas=1;persist=sync"
    for d in (Durability.MEMORY, Durability.REPLICATED, Durability.PERSISTED, Durability.DURABLE):
        assert Durability.decode(d.encode()) == d


@pytest.mark.parametrize(
    "garbage",
    [
        "",
        "x",
        "replicas=1",
        "replicas=a;persist=none",
        "replicas=1;persist=zzz",
        "replicas=-1;persist=none",
        "replicas=1;persist=none;extra=1",
    ],
)
def test_durability_decode_rejects_garbage(garbage: str) -> None:
    with pytest.raises(ConfigurationError):
        Durability.decode(garbage)


@pytest.mark.parametrize("policy", [Durability.PERSISTED, Durability.DURABLE])
def test_store_policies_need_a_store(policy: Durability) -> None:
    with pytest.raises(ConfigurationError, match="store"):
        check_supported(policy, has_store=False)


def test_memory_and_replicated_need_no_store() -> None:
    check_supported(Durability.MEMORY, has_store=False)
    check_supported(Durability.REPLICATED, has_store=False)


@pytest.mark.parametrize(
    "policy",
    [Durability(replicas=4), Durability(replicas=1, persist=Persist.ASYNC)],
)
def test_unsupported_policies(policy: Durability) -> None:
    with pytest.raises(ConfigurationError):
        check_supported(policy, has_store=True)


def test_min_replicas_round_trip() -> None:
    d = Durability(replicas=2, min_replicas=1)
    assert d.encode() == "replicas=2;persist=none;min=1"
    assert Durability.decode(d.encode()) == d


def test_old_format_is_unchanged_without_min() -> None:
    assert Durability.REPLICATED.encode() == "replicas=1;persist=none"
    assert Durability.decode("replicas=1;persist=none") == Durability.REPLICATED


def test_min_equal_to_replicas_is_the_same_policy() -> None:
    d = Durability(replicas=1, min_replicas=1)
    assert d == Durability.REPLICATED
    assert hash(d) == hash(Durability.REPLICATED)


def test_required_is_min_when_set_else_replicas() -> None:
    assert Durability(replicas=2).required == 2
    assert Durability(replicas=2, min_replicas=1).required == 1
    assert Durability(replicas=2, min_replicas=0).required == 0


@pytest.mark.parametrize(
    "garbage",
    ["replicas=1;persist=none;min=2", "replicas=1;persist=none;min=-1"],
)
def test_decode_rejects_bad_min(garbage: str) -> None:
    with pytest.raises(ConfigurationError):
        Durability.decode(garbage)


def test_check_supported_accepts_min_below_replicas() -> None:
    check_supported(Durability(replicas=2, min_replicas=1), has_store=False)
    check_supported(Durability(replicas=1, min_replicas=0), has_store=False)


def test_check_supported_rejects_min_above_replicas() -> None:
    with pytest.raises(ConfigurationError, match="min_replicas"):
        check_supported(Durability(replicas=2, min_replicas=3), has_store=False)


# Retry


def test_backoff_without_jitter_grows_by_factor() -> None:
    backoff = Backoff(jitter=0.0)
    rng = random.Random(0)
    assert [backoff.delay(n, rng).total_seconds() for n in (1, 2, 3, 4)] == [10, 20, 40, 80]


def test_backoff_never_exceeds_max() -> None:
    backoff = Backoff(max=timedelta(minutes=5))
    rng = random.Random(0)
    for n in (10, 50, 5000):
        for _ in range(50):
            assert backoff.delay(n, rng) <= timedelta(minutes=5)


def test_backoff_jitter_stays_within_ten_percent() -> None:
    backoff = Backoff()
    rng = random.Random(42)
    delays = [backoff.delay(3, rng).total_seconds() for _ in range(500)]
    assert all(36.0 <= d <= 44.0 for d in delays)
    assert len(set(delays)) > 100
    assert min(delays) < 37 and max(delays) > 43


def test_backoff_repeats_for_a_seed() -> None:
    assert Backoff().delay(2, random.Random(7)) == Backoff().delay(2, random.Random(7))


def test_backoff_rejects_attempt_zero() -> None:
    with pytest.raises(ValueError):
        Backoff().delay(0, random.Random(0))


def test_is_expired() -> None:
    assert not is_expired(make_job(), T0 + timedelta(days=999))
    job = make_job(expires_at=T0 + timedelta(minutes=1))
    assert not is_expired(job, T0 + timedelta(minutes=1))
    assert is_expired(job, T0 + timedelta(minutes=1, microseconds=1))


def test_next_retry_uses_the_attempt_number() -> None:
    now = T0 + timedelta(hours=1)
    backoff = Backoff(base=timedelta(seconds=5), factor=3, jitter=0.0)
    assert next_retry_at(make_job(attempt=3), now, random.Random(0), backoff) == now + timedelta(
        seconds=45
    )


# Payloads


def test_accepts_nested_json() -> None:
    payload: dict[str, Any] = {
        "a": 1,
        "b": [1.5, "x", None, True, {"c": []}],
        "d": {},
        "e": -0.0,
        "f": 2**70,
    }
    assert validate_payload(payload) is payload
    assert decode_payload(encode_payload(payload)) == payload


def test_encoding_is_compact() -> None:
    assert encode_payload({"a": [1, 2], "b": "x"}) == b'{"a":[1,2],"b":"x"}'


@pytest.mark.parametrize(
    ("payload", "path"),
    [
        ({"t": (1, 2)}, "payload.t"),
        ({"when": datetime(2030, 1, 1, tzinfo=UTC)}, "payload.when"),
        ({"x": float("nan")}, "payload.x"),
        ({"x": [1, float("inf")]}, "payload.x[1]"),
        ({"x": {1: "a"}}, "payload.x"),
        ({"s": {1, 2}}, "payload.s"),
        ({"deep": {"l": [{"b": b"raw"}]}}, "payload.deep.l[0].b"),
    ],
)
def test_rejection_names_the_bad_part(payload: dict, path: str) -> None:
    with pytest.raises(PayloadNotSerializable) as e:
        validate_payload(payload)
    assert path in str(e.value)


@pytest.mark.parametrize("bad", [[1], "x", None, 5, {1: 2}])
def test_rejects_non_dicts_and_non_string_keys(bad: object) -> None:
    with pytest.raises(PayloadNotSerializable):
        validate_payload(bad)


def test_decode_payload_rejects_garbage() -> None:
    for data in (b"\xff\xfe", b"{", b"[1]", b"NaN"):
        with pytest.raises(PayloadNotSerializable):
            decode_payload(data)
