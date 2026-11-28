"""deferd: delayed jobs across Kubernetes pods, with no broker or database.

Jobs live in memory on the pod that received them, with a backup copy on another pod
(preferably on another node). If a pod dies, the backup takes its jobs over.
"""

from deferd.errors import (
    CapacityExceeded,
    ConfigurationError,
    DeferdError,
    DurabilityNotSatisfied,
    PayloadNotSerializable,
    PayloadTooLarge,
    PermanentError,
    SchedulerShuttingDown,
    SchedulerUnavailable,
    UnknownHandler,
)
from deferd.jobs import Backoff, Durability, JobContext, Persist
from deferd.scheduler import Scheduler

__version__ = "0.0.2"

__all__ = [
    "Backoff",
    "CapacityExceeded",
    "ConfigurationError",
    "DeferdError",
    "Durability",
    "DurabilityNotSatisfied",
    "JobContext",
    "PayloadNotSerializable",
    "PayloadTooLarge",
    "PermanentError",
    "Persist",
    "Scheduler",
    "SchedulerShuttingDown",
    "SchedulerUnavailable",
    "UnknownHandler",
]
