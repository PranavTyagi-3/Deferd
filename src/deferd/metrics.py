"""Metrics, kept in memory and served as Prometheus text on /metrics.

Counters only go up, gauges are set to a value, and observations (durations, lateness) are
reported as a count and a sum.
"""

from collections import defaultdict

# Metric names
JOBS_PENDING = "deferd_jobs_pending"  # gauge: jobs this pod owns
JOBS_FINISHED = "deferd_jobs_finished_total"  # counter, by state
JOB_LATENESS = "deferd_job_lateness_seconds"  # how late jobs start: the main health signal
JOB_DURATION = "deferd_job_duration_seconds"
RETRIES = "deferd_retries_total"
TAKEOVERS = "deferd_takeovers_total"  # jobs taken over from a failed pod, by reason
UNDER_REPLICATED = "deferd_under_replicated_jobs"  # gauge: jobs with only one copy
SINGLE_COPY = "deferd_single_copy_seconds"  # how long a job had only one copy
WEAKLY_PLACED = "deferd_weakly_placed_total"  # backups that had to go on the owner's node
# counter: jobs accepted with min_replicas=0 although no backup acknowledged
ACCEPTED_WITHOUT_BACKUP = "deferd_accepted_without_backup_total"
HANDOFF_FAILED = "deferd_handoff_failed_total"  # jobs no pod took at shutdown
MEMBERS = "deferd_members"  # gauge, by membership state
EVENT_LOOP_LAG = "deferd_event_loop_lag_seconds"
# gauge: state changes of persisted jobs the store hasn't confirmed yet
STORE_PENDING_WRITES = "deferd_store_pending_writes"
BACKUP_BYTES = "deferd_backup_bytes"  # gauge: bytes of copies held for other pods
STORE_UP = "deferd_store_up"  # gauge: 1 if the store answered its last health check, else 0
STORE_CLAIMED = "deferd_store_claimed_total"  # counter: jobs claimed from dead owners in the store

GAUGES = {JOBS_PENDING, UNDER_REPLICATED, MEMBERS, STORE_PENDING_WRITES, STORE_UP, BACKUP_BYTES}

LabelKey = tuple[tuple[str, str], ...]


def _key(labels: dict[str, str] | None) -> LabelKey:
    return tuple(sorted((labels or {}).items()))


class Metrics:
    def __init__(self) -> None:
        self.counters: dict[tuple[str, LabelKey], float] = defaultdict(float)
        self.gauges: dict[tuple[str, LabelKey], float] = {}
        self.observed: dict[tuple[str, LabelKey], list[float]] = defaultdict(list)

    def inc(self, name: str, value: float = 1.0, labels: dict[str, str] | None = None) -> None:
        self.counters[(name, _key(labels))] += value

    def set(self, name: str, value: float, labels: dict[str, str] | None = None) -> None:
        self.gauges[(name, _key(labels))] = value

    def observe(self, name: str, value: float, labels: dict[str, str] | None = None) -> None:
        samples = self.observed[(name, _key(labels))]
        samples.append(value)
        if len(samples) > 10_000:  # keep memory bounded; the sum and count stay right below
            del samples[: len(samples) - 10_000]

    # Reading, for tests and /metrics

    def counter(self, name: str, labels: dict[str, str] | None = None) -> float:
        return self.counters.get((name, _key(labels)), 0.0)

    def gauge(self, name: str, labels: dict[str, str] | None = None) -> float | None:
        return self.gauges.get((name, _key(labels)))

    def observations(self, name: str, labels: dict[str, str] | None = None) -> list[float]:
        return list(self.observed.get((name, _key(labels)), []))

    def render(self) -> bytes:
        lines: list[str] = []
        for (name, key), value in sorted(self.counters.items()):
            lines.append(f"{name}{_labels(key)} {value}")
        for (name, key), value in sorted(self.gauges.items()):
            lines.append(f"{name}{_labels(key)} {value}")
        for (name, key), samples in sorted(self.observed.items()):
            lines.append(f"{name}_count{_labels(key)} {len(samples)}")
            lines.append(f"{name}_sum{_labels(key)} {sum(samples)}")
        return ("\n".join(lines) + "\n").encode()


def _labels(key: LabelKey) -> str:
    if not key:
        return ""
    parts = []
    for name, value in key:
        value = value.replace("\\", "\\\\").replace('"', '\\"')
        parts.append(f'{name}="{value}"')
    return "{" + ",".join(parts) + "}"
