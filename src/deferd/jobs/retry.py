"""When a failed job tries again."""

import random
from dataclasses import dataclass
from datetime import datetime, timedelta

from deferd.jobs.job import Job


@dataclass(frozen=True, slots=True)
class Backoff:
    """Wait base * factor^(attempt-1) before retrying, with +-jitter, never more than max.
    The defaults wait 10 s, 20 s, 40 s, ... up to an hour."""

    base: timedelta = timedelta(seconds=10)
    factor: float = 2.0
    max: timedelta = timedelta(hours=1)
    jitter: float = 0.1

    def delay(self, attempt: int, rng: random.Random) -> timedelta:
        if attempt < 1:
            raise ValueError("attempts start at 1")
        cap = self.max.total_seconds()
        try:
            seconds = self.base.total_seconds() * self.factor ** (attempt - 1)
        except OverflowError:
            seconds = cap
        seconds = min(seconds, cap) * (1 + rng.uniform(-self.jitter, self.jitter))
        return min(timedelta(seconds=seconds), self.max)


def next_retry_at(job: Job, now: datetime, rng: random.Random, backoff: Backoff) -> datetime:
    return now + backoff.delay(job.attempt, rng)


def is_expired(job: Job, at: datetime) -> bool:
    """Would an attempt starting at `at` be too late?"""
    return job.expires_at is not None and at > job.expires_at
