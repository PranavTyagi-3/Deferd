"""Handlers: the functions jobs call, and the settings each one runs with."""

import inspect
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from deferd.errors import ConfigurationError, UnknownHandler
from deferd.jobs.durability import Durability
from deferd.jobs.job import JobContext
from deferd.jobs.retry import Backoff

# async def send_reminder(payload: dict, ctx: JobContext) -> None
HandlerFunc = Callable[[dict[str, Any], JobContext], Awaitable[None]]


@dataclass(frozen=True, slots=True)
class Handler:
    name: str
    func: HandlerFunc
    timeout: timedelta
    max_attempts: int
    retry: Backoff
    expires_after: timedelta | None
    durability: Durability
    retain_for: timedelta | None = None  # None: the scheduler's finished_retention


class Handlers:
    def __init__(self) -> None:
        self._by_name: dict[str, Handler] = {}

    def add(self, handler: Handler) -> None:
        if not inspect.iscoroutinefunction(handler.func):
            raise ConfigurationError(f"handler {handler.name!r} must be an async def function")
        if handler.name in self._by_name:
            raise ConfigurationError(f"handler {handler.name!r} is already registered")
        self._by_name[handler.name] = handler

    def get(self, name: str) -> Handler:
        if name not in self._by_name:
            raise UnknownHandler(f"no handler registered under {name!r}")
        return self._by_name[name]

    def names(self) -> list[str]:
        return sorted(self._by_name)

    def __contains__(self, name: object) -> bool:
        return name in self._by_name

    def __iter__(self) -> Iterator[Handler]:
        return iter(self._by_name.values())
