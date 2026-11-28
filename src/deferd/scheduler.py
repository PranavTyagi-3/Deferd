"""Scheduler: the one class most users touch.

    scheduler = Scheduler(app_name="shop")

    @scheduler.handler(timeout=timedelta(seconds=30))
    async def send_reminder(payload: dict, ctx: JobContext) -> None:
        ...

    async with scheduler.run():                      # embedded in a single-process app
        await scheduler.schedule("send_reminder", {"user": 7}, delay=timedelta(hours=1))

Or run it as its own process with `deferd run app.module:scheduler`, and schedule from web
workers through `scheduler.client()`.
"""

import asyncio
import random
from collections.abc import Callable
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from deferd.clock import Clock
from deferd.config import Settings, check_retention
from deferd.engine.handlers import Handler, HandlerFunc, Handlers
from deferd.errors import ConfigurationError
from deferd.jobs.durability import Durability, check_supported
from deferd.jobs.job import JobState
from deferd.jobs.retry import Backoff
from deferd.metrics import Metrics
from deferd.node import Node


class Scheduler:
    def __init__(
        self,
        *,
        app_name: str,
        discovery=None,
        store=None,
        default_durability: Durability | str | None = None,
        on_succeeded: Callable | None = None,
        on_dead: Callable | None = None,
        on_expired: Callable | None = None,
        clock: Clock | None = None,
        rng: random.Random | None = None,
        metrics: Metrics | None = None,
        **settings: Any,
    ) -> None:
        """Any config.Settings field can be passed as a keyword argument.

        Settings come from the defaults, then DEFERD_* environment variables, then these
        arguments. discovery defaults to "static"; static discovery with no peers is a cluster
        of one. on_succeeded / on_dead / on_expired are called with the job when it reaches
        that final state. clock, rng and metrics are for tests.
        """
        if discovery is not None:
            settings["discovery"] = discovery
        if store is not None:
            settings["store"] = store
        if default_durability is not None:
            settings["default_durability"] = Durability.parse(default_durability)
        self.settings = Settings.from_env(app_name=app_name, **settings)
        check_supported(self.settings.default_durability, self.settings.has_store)
        self.hooks = {}
        for state, hook in (
            (JobState.SUCCEEDED, on_succeeded),
            (JobState.DEAD, on_dead),
            (JobState.EXPIRED, on_expired),
        ):
            if hook is not None:
                self.hooks[state] = hook
        self.clock = clock if clock is not None else Clock()
        self.rng = rng if rng is not None else random.Random()
        self.metrics = metrics
        self.handlers = Handlers()
        self.attempt_observers: list[Callable] = []
        self.node: Node | None = None

    def add_attempt_observer(self, observer: Callable) -> None:
        """Call observer(job, result) after every attempt. Used by the pytest plugin."""
        self.attempt_observers.append(observer)
        if self.node is not None:
            self.node.engine.attempt_observers.append(observer)

    def handler(
        self,
        *,
        name: str | None = None,
        timeout: timedelta | None = None,
        max_attempts: int | None = None,
        expires_after: timedelta | None = None,
        retry: Backoff | None = None,
        durability: Durability | str | None = None,
        retain_for: timedelta | None = None,
    ) -> Callable[[HandlerFunc], HandlerFunc]:
        """Register an async handler. Options left out use the Scheduler's defaults.

        Checked right away: a non-async function, a duplicate name, a non-positive limit, or a
        durability this deployment can't keep raise ConfigurationError here.
        """
        s = self.settings
        timeout = s.default_timeout if timeout is None else timeout
        max_attempts = s.default_max_attempts if max_attempts is None else max_attempts
        expires_after = s.default_expires_after if expires_after is None else expires_after
        policy = s.default_durability if durability is None else Durability.parse(durability)
        if timeout <= timedelta():
            raise ConfigurationError("handler timeout must be positive")
        if max_attempts < 1:
            raise ConfigurationError("max_attempts must be at least 1")
        if expires_after is not None and expires_after <= timedelta():
            raise ConfigurationError("expires_after must be positive")
        if retain_for is not None:
            check_retention("retain_for", retain_for)
        check_supported(policy, s.has_store)

        def register(func: HandlerFunc) -> HandlerFunc:
            # The qualified name, without the "<locals>" part for a function inside a function.
            default_name = getattr(func, "__qualname__", repr(func)).rsplit("<locals>.", 1)[-1]
            self.handlers.add(
                Handler(
                    name=name or default_name,
                    func=func,
                    timeout=timeout,
                    max_attempts=max_attempts,
                    retry=retry or s.default_retry,
                    expires_after=expires_after,
                    durability=policy,
                    retain_for=retain_for,
                )
            )
            return func

        return register

    async def schedule(
        self,
        handler: str,
        payload: dict[str, Any],
        *,
        delay: timedelta | None = None,
        at: datetime | None = None,
        durability: Durability | str | None = None,
    ) -> UUID:
        """Check the job, then return once it is safely stored (with its backup copy).

        Pass delay or at, not both; with neither the job is due now, and an `at` in the past
        also means now. Raises UnknownHandler, PayloadNotSerializable, ConfigurationError,
        CapacityExceeded, DurabilityNotSatisfied or SchedulerShuttingDown.
        """
        if self.node is None:
            raise ConfigurationError(
                "the scheduler isn't running: call schedule() inside `async with scheduler.run():`"
            )
        return await self.node.engine.schedule(
            handler, payload, delay=delay, at=at, durability=durability
        )

    @asynccontextmanager
    async def run(self):
        """Embedded mode: join the cluster, and leave gracefully on exit."""
        node = await self._build(dedicated=False)
        await node.start()
        try:
            yield
        finally:
            await node.stop()

    async def serve(self, stop: asyncio.Event | None = None, *, signals: bool = True) -> None:
        """Dedicated process mode (`deferd run`): run with the local socket for web workers
        until SIGTERM/SIGINT (or until `stop` is set), then leave gracefully."""
        node = await self._build(dedicated=True)
        await node.serve(stop, handle_signals=signals)

    async def shutdown(self) -> None:
        """Leave gracefully: hand off jobs and wait for running ones. Safe to call twice."""
        if self.node is not None:
            await self.node.stop()

    def client(self, *, sync: bool = False):
        """For web workers in dedicated mode: a client of the scheduler process on this pod.
        sync=True gives a blocking client for Flask and classic Django workers."""
        from deferd.local import LocalClient, SyncLocalClient, default_endpoint

        endpoint = self.settings.socket or default_endpoint(self.settings.app_name)
        return SyncLocalClient(endpoint) if sync else LocalClient(endpoint)

    async def _build(self, dedicated: bool) -> Node:
        if self.node is not None and not self.node.stopped:
            raise ConfigurationError("this scheduler is already running")
        node = await Node.build(
            self.settings,
            self.handlers,
            clock=self.clock,
            rng=self.rng,
            hooks=self.hooks,
            metrics=self.metrics,
            dedicated=dedicated,
        )
        node.engine.attempt_observers.extend(self.attempt_observers)
        self.node = node
        return node
