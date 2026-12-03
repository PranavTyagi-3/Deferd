"""Settings validation and check_supported."""

from datetime import timedelta
from typing import Any

import pytest

from deferd.config import Settings, parse_seconds
from deferd.errors import ConfigurationError
from deferd.jobs.durability import Durability, Persist, check_supported


def test_defaults() -> None:
    s = Settings(app_name="ns")
    assert s.default_durability == Durability.REPLICATED
    assert s.default_timeout == timedelta(minutes=5)
    assert s.default_max_attempts == 5
    assert s.default_expires_after is None
    assert s.max_pending_jobs == 200_000
    assert s.max_pending_bytes == 256 * 1024 * 1024
    assert s.job_overhead_bytes == 512
    assert s.catch_up_rate == 100.0
    assert s.socket is None
    s.validate()


def test_durability_names_are_parsed() -> None:
    s = Settings(app_name="ns", default_durability="memory")  # type: ignore[arg-type]
    assert s.default_durability == Durability.MEMORY


@pytest.mark.parametrize(
    "overrides",
    [
        {"app_name": ""},
        {"default_durability": Durability.PERSISTED},
        {"default_timeout": timedelta()},
        {"default_expires_after": timedelta()},
        {"default_max_attempts": 0},
        {"max_pending_jobs": 0},
        {"max_pending_bytes": 0},
        {"max_concurrency": 0},
        {"catch_up_rate": 0.0},
        {"catch_up_burst": 0},
        {"job_overhead_bytes": -1},
        {"shutdown_grace": timedelta(seconds=-1)},
        {"admin_port": 70000},
    ],
)
def test_validate_rejects(overrides: dict[str, Any]) -> None:
    kwargs: dict[str, Any] = {"app_name": "ns", **overrides}
    with pytest.raises(ConfigurationError):
        Settings(**kwargs).validate()


@pytest.mark.parametrize("policy", [Durability.MEMORY, Durability.REPLICATED])
def test_phase1_presets_supported(policy: Durability) -> None:
    check_supported(policy, has_store=False)


@pytest.mark.parametrize("policy", [Durability.PERSISTED, Durability.DURABLE])
def test_persisted_presets_need_a_store(policy: Durability) -> None:
    with pytest.raises(ConfigurationError, match="need a store"):
        check_supported(policy, has_store=False)
    check_supported(policy, has_store=True)


@pytest.mark.parametrize(
    "policy",
    [Durability(replicas=4), Durability(replicas=-1), Durability(persist=Persist.ASYNC)],
)
def test_unsupported_policies(policy: Durability) -> None:
    with pytest.raises(ConfigurationError):
        check_supported(policy, has_store=True)


# ---------------------------------------------------------------- from_env


def test_from_env_reads_deferd_variables() -> None:
    env = {
        "DEFERD_APP_NAME": "orders",
        "DEFERD_DISCOVERY": "static",
        "DEFERD_SELF_ID": "a",
        "DEFERD_PEERS": "a=127.0.0.1:7001, b=127.0.0.1:7002,c=127.0.0.1",
        "DEFERD_NODES": "a=h1,b=h2",
        "DEFERD_CLUSTER_PORT": "7003",
        "DEFERD_ADMIN_PORT": "0",
        "DEFERD_SOCKET": "tcp:127.0.0.1:7100",
        "DEFERD_DEFAULT_DURABILITY": "memory",
        "DEFERD_HEARTBEAT_INTERVAL": "0.2",
        "DEFERD_SUSPECT_AFTER": "0.6",
        "DEFERD_DEAD_AFTER": "2",
        "DEFERD_TAKEOVER_DELAY": "1",
        "DEFERD_JOIN_TIMEOUT": "2.5",
        "DEFERD_SHUTDOWN_GRACE": "5",
        "DEFERD_WATCHDOG": "false",
        "DEFERD_SECRET": "s3cret",
    }
    s = Settings.from_env(env)
    assert s.app_name == "orders"
    assert s.self_id == "a"
    assert s.peers == {"a": "127.0.0.1:7001", "b": "127.0.0.1:7002", "c": "127.0.0.1"}
    assert s.static_peers()["c"] == "127.0.0.1:7003"  # a bare host gets cluster_port
    assert s.nodes == {"a": "h1", "b": "h2"}
    assert (s.cluster_port, s.admin_port, s.socket) == (7003, 0, "tcp:127.0.0.1:7100")
    assert s.default_durability == Durability.MEMORY
    assert s.heartbeat_interval == timedelta(seconds=0.2)
    assert s.suspect_after == timedelta(seconds=0.6)
    assert s.dead_after == timedelta(seconds=2)
    assert s.join_timeout == timedelta(seconds=2.5)
    assert s.shutdown_grace == timedelta(seconds=5)
    assert s.takeover_delay == timedelta(seconds=1)
    assert s.watchdog is False
    assert s.secret == b"s3cret"
    assert not s.standalone
    s.validate()


def test_code_takes_precedence_over_env() -> None:
    env = {"DEFERD_ADMIN_PORT": "9999", "DEFERD_DEFAULT_DURABILITY": "memory", "DEFERD_SECRET": "x"}
    s = Settings.from_env(
        env, app_name="ns", admin_port=0, default_durability=Durability.REPLICATED, secret=b"y"
    )
    assert s.admin_port == 0
    assert s.default_durability == Durability.REPLICATED
    assert s.secret == b"y"


def test_secret_comes_from_the_variable_named_by_secret_env() -> None:
    env = {"DEFERD_SECRET_ENV": "MY_SECRET", "MY_SECRET": "abc", "DEFERD_SECRET": "other"}
    assert Settings.from_env(env, app_name="ns").secret == b"abc"
    s = Settings(app_name="ns", secret_env="MY_SECRET")
    assert s.resolved_secret({"MY_SECRET": "z"}) == b"z"
    assert s.resolved_secret({}) is None


@pytest.mark.parametrize(
    ("var", "value"),
    [
        ("DEFERD_ADMIN_PORT", "ninety"),
        ("DEFERD_DEAD_AFTER", "soon"),
        ("DEFERD_DEAD_AFTER", "inf"),
        ("DEFERD_PEERS", "a=1.2.3.4:1,a=1.2.3.4:2"),
        ("DEFERD_PEERS", "nonsense"),
        ("DEFERD_WATCHDOG", "maybe"),
        ("DEFERD_DEFAULT_DURABILITY", "sometimes"),
    ],
)
def test_from_env_rejects_bad_values(var: str, value: str) -> None:
    with pytest.raises(ConfigurationError, match=var):
        Settings.from_env({var: value}, app_name="ns")


def test_from_env_needs_an_app_name_and_known_settings() -> None:
    with pytest.raises(ConfigurationError, match="app_name is required"):
        Settings.from_env({})
    with pytest.raises(ConfigurationError, match="unknown setting"):
        Settings.from_env({}, app_name="ns", max_pending=1)


@pytest.mark.parametrize(
    "overrides",
    [
        {"heartbeat_interval": timedelta()},
        {"suspect_after": timedelta(seconds=20)},  # > dead_after
        {"heartbeat_interval": timedelta(seconds=3)},  # not shorter than suspect_after
        {"join_timeout": timedelta()},
        {"takeover_delay": timedelta(seconds=-1)},
        {"rereplication_rate": 0.0},
        {"discovery": "consul"},
        {"peers": {"a": "127.0.0.1:1"}},  # no self_id
        {"peers": {"a": "127.0.0.1:1"}, "self_id": "b"},
        {"peers": {"a": "127.0.0.1:x"}, "self_id": "a"},
    ],
)
def test_validate_rejects_cluster_settings(overrides: dict[str, Any]) -> None:
    kwargs: dict[str, Any] = {"app_name": "ns", "secret": b"s", **overrides}
    with pytest.raises(ConfigurationError):
        Settings(**kwargs).validate()


# ---------------------------------------------------------------- secret rules

_LOOPBACK = {"a": "127.0.0.1:7001", "b": "localhost:7002", "c": "[::1]:7003"}


def test_secret_optional_on_static_loopback_with_a_warning(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.delenv("DEFERD_SECRET", raising=False)
    Settings(app_name="ns", self_id="a", peers=_LOOPBACK).validate()
    assert "no cluster secret" in caplog.text


def test_secret_not_needed_for_a_cluster_of_one(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DEFERD_SECRET", raising=False)
    s = Settings(app_name="ns")
    assert s.standalone
    s.validate()


@pytest.mark.parametrize(
    "overrides",
    [
        {"self_id": "a", "peers": {"a": "10.0.0.1:7946", "b": "127.0.0.1:7946"}},
        {"self_id": "a", "peers": _LOOPBACK, "bind_host": "0.0.0.0"},
        {"discovery": "kubernetes"},
    ],
)
def test_secret_required_otherwise(
    monkeypatch: pytest.MonkeyPatch, overrides: dict[str, Any]
) -> None:
    monkeypatch.delenv("DEFERD_SECRET", raising=False)
    s = Settings(app_name="ns", **overrides)
    with pytest.raises(ConfigurationError, match="secret is required"):
        s.validate()
    s.validate(network=False)  # an injected transport: no secret check
    s.secret = b"s"
    s.validate()


def test_secret_from_env_satisfies_the_rule(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DEFERD_SECRET", "from-env")
    Settings(app_name="ns", discovery="kubernetes").validate()


# ---------------------------------------------------------------- store settings


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("30", timedelta(seconds=30)),
        ("2.5", timedelta(seconds=2.5)),
        ("30s", timedelta(seconds=30)),
        ("10m", timedelta(minutes=10)),
        ("12h", timedelta(hours=12)),
        ("7d", timedelta(days=7)),
        ("1.5h", timedelta(minutes=90)),
    ],
)
def test_parse_seconds_accepts_unit_suffixes(raw: str, expected: timedelta) -> None:
    assert parse_seconds(raw) == expected


@pytest.mark.parametrize("raw", ["", "s", "10x", "m10", "inf", "nan"])
def test_parse_seconds_rejects_garbage(raw: str) -> None:
    with pytest.raises(ValueError):
        parse_seconds(raw)


def test_store_settings_from_env() -> None:
    s = Settings.from_env(
        {
            "DEFERD_APP_NAME": "ns",
            "DEFERD_STORE": "mysql://u:p@db/app",
            "DEFERD_FINISHED_RETENTION": "3d",
            "DEFERD_ALLOW_UNSAFE_STORE": "true",
        }
    )
    assert s.store == "mysql://u:p@db/app"
    assert s.finished_retention == timedelta(days=3)
    assert s.allow_unsafe_store is True
    assert Settings(app_name="ns").finished_retention == timedelta(days=7)


def test_finished_retention_must_be_at_least_ten_minutes() -> None:
    Settings(app_name="ns", finished_retention=timedelta(minutes=10)).validate()
    with pytest.raises(ConfigurationError, match="late write"):
        Settings(app_name="ns", finished_retention=timedelta(minutes=9)).validate()


# ---------------------------------------------------------------- backup memory settings


def test_backup_memory_settings_defaults() -> None:
    s = Settings(app_name="ns")
    assert s.max_backup_bytes is None  # auto: see Replication
    assert s.backup_overhead_bytes == 5120
    assert s.memory_high_water == 0.8
    s.validate(network=False)


def test_max_backup_bytes_from_env_and_code() -> None:
    env = {"DEFERD_MAX_BACKUP_BYTES": "268435456", "DEFERD_MEMORY_HIGH_WATER": "0.9"}
    s = Settings.from_env(env, app_name="ns")
    assert (s.max_backup_bytes, s.memory_high_water) == (256 * 1024 * 1024, 0.9)
    assert Settings.from_env(env, app_name="ns", max_backup_bytes=5).max_backup_bytes == 5
    with pytest.raises(ConfigurationError, match="DEFERD_MAX_BACKUP_BYTES"):
        Settings.from_env({"DEFERD_MAX_BACKUP_BYTES": "lots"}, app_name="ns")


def test_backup_memory_settings_are_validated() -> None:
    for name, value in (
        ("max_backup_bytes", 0),
        ("backup_overhead_bytes", -1),
        ("memory_high_water", 0),
        ("memory_high_water", 1.5),
    ):
        bad: dict[str, Any] = {name: value}
        with pytest.raises(ConfigurationError, match=name):
            Settings(app_name="ns", **bad).validate(network=False)
