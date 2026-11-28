"""Small helpers shared by the tests."""

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

from deferd.jobs.durability import Durability
from deferd.jobs.job import Job, JobState

T0 = datetime(2030, 1, 1, tzinfo=UTC)


def make_job(
    state: JobState = JobState.PENDING,
    version: int = 0,
    durability: Durability = Durability.MEMORY,
    id: UUID | None = None,
    **fields: Any,
) -> Job:
    """A job due at T0. Any other Job field can be set by keyword."""
    job = Job(
        id=id or uuid4(),
        app_name="ns",
        handler="h",
        payload={},
        durability=durability,
        original_due_at=T0,
        due_at=T0,
        expires_at=None,
        max_attempts=3,
        timeout=timedelta(minutes=1),
        created_at=T0,
        updated_at=T0,
        state=state,
        version=version,
    )
    for name, value in fields.items():
        setattr(job, name, value)
    return job
