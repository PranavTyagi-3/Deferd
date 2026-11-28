"""The Scheduler facade: construction, handler registration, run()."""

from datetime import timedelta
from typing import Any

import pytest

import deferd
from deferd import Backoff, ConfigurationError, Durability, JobContext, Scheduler
from deferd.testing import FakeClock

type Payload = dict[str, Any]


def test_public_exports() -> None:
    for name in ("JobContext", "SchedulerUnavailable", "Scheduler", "Durability"):
        assert name in deferd.__all__
        assert getattr(deferd, name) is not None


def test_settings_from_keyword_arguments() -> None:
    sched = Scheduler(app_name="orders", default_durability="memory", max_pending_jobs=10)
    assert sched.settings.default_durability == Durability.MEMORY
    assert sched.settings.max_pending_jobs == 10


def test_unknown_setting_raises_configuration_error() -> None:
    with pytest.raises(ConfigurationError, match="max_pending"):
        Scheduler(app_name="orders", max_pending=10)


def test_unknown_durability_name_raises() -> None:
    with pytest.raises(ConfigurationError, match="unknown durability"):
        Scheduler(app_name="orders", default_durability="sometimes")


def test_handler_defaults_and_overrides() -> None:
    retry = Backoff(base=timedelta(seconds=1))
    sched = Scheduler(
        app_name="o",
        default_durability="memory",
        default_timeout=timedelta(seconds=9),
        default_expires_after=timedelta(hours=2),
    )

    @sched.handler()
    async def plain(payload: Payload, ctx: JobContext) -> None: ...

    @sched.handler(name="custom", timeout=timedelta(seconds=1), max_attempts=2, retry=retry)
    async def other(payload: Payload, ctx: JobContext) -> None: ...

    registry = sched.handlers
    spec = registry.get("plain")  # "<locals>." is stripped from the qualified name
    assert (spec.timeout, spec.max_attempts, spec.retry) == (timedelta(seconds=9), 5, Backoff())
    assert spec.expires_after == timedelta(hours=2)
    assert spec.durability == Durability.MEMORY
    custom = registry.get("custom")
    assert (custom.timeout, custom.max_attempts, custom.retry) == (timedelta(seconds=1), 2, retry)
    assert other.__name__ == "other"  # the decorator returns the function unchanged


@pytest.mark.parametrize(
    "kwargs",
    [
        {"timeout": timedelta()},
        {"max_attempts": 0},
        {"expires_after": timedelta(seconds=-1)},
        {"durability": Durability(replicas=4)},
        {"durability": "nope"},
    ],
)
def test_handler_options_are_validated_eagerly(kwargs: dict[str, Any]) -> None:
    sched = Scheduler(app_name="o", default_durability="memory")
    with pytest.raises(ConfigurationError):
        sched.handler(**kwargs)


def test_duplicate_handler_name_raises() -> None:
    sched = Scheduler(app_name="o", default_durability="memory")

    async def h(payload: Payload, ctx: JobContext) -> None: ...

    sched.handler(name="x")(h)
    with pytest.raises(ConfigurationError, match="already registered"):
        sched.handler(name="x")(h)


async def test_run_twice_at_once_raises_and_rerun_after_exit_works() -> None:
    clock = FakeClock()
    sched = Scheduler(app_name="o", default_durability="memory", clock=clock, watchdog=False)
    assert sched.node is None
    async with sched.run():
        assert sched.node is not None
        with pytest.raises(ConfigurationError, match="already running"):
            async with sched.run():
                pass
    async with sched.run():
        assert sched.node is not None and sched.node.engine.accepting


async def test_run_validates_settings() -> None:
    sched = Scheduler(app_name="o", default_durability="memory", max_concurrency=0)
    with pytest.raises(ConfigurationError, match="max_concurrency"):
        async with sched.run():
            pass


async def test_handler_registered_while_running_is_usable() -> None:
    clock = FakeClock()
    sched = Scheduler(app_name="o", default_durability="memory", clock=clock, watchdog=False)
    seen: list[Payload] = []
    async with sched.run():

        @sched.handler()
        async def late(payload: Payload, ctx: JobContext) -> None:
            seen.append(payload)

        await sched.schedule("late", {"k": 1})
        await clock.settle()
    assert seen == [{"k": 1}]


async def test_watchdog_runs_with_the_node_on_a_real_clock() -> None:
    sched = Scheduler(app_name="o", default_durability="memory", admin_port=0)
    async with sched.run():
        assert sched.node is not None and sched.node.watchdog is not None


async def test_no_watchdog_on_a_fake_clock() -> None:
    clock = FakeClock()
    sched = Scheduler(app_name="o", default_durability="memory", clock=clock)
    async with sched.run():
        assert sched.node is not None and sched.node.watchdog is None
        assert sched.node.admin is None  # a fake clock means a test: no admin port
