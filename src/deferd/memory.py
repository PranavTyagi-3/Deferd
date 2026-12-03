"""How much memory this process may use, and how much it uses (Linux containers).

Both numbers come from the container's cgroup (v2 first, then v1). With no limit, or when the
files can't be read (Windows, a laptop), the answers are None and the memory checks are off.
"""

import logging
from pathlib import Path

log = logging.getLogger("deferd.memory")

CGROUP = "/sys/fs/cgroup"
NO_LIMIT = 1 << 60  # cgroup v1 reports "no limit" as a huge number
MIB = 1024 * 1024
DEFAULT_BACKUP_BYTES = 512 * MIB  # when the pod has no memory limit
BACKUP_SHARE = 0.4  # of the container limit, held as copies for other pods
CHECK_EVERY = 1.0  # seconds between reads of the cgroup files


def read_number(path: Path) -> int | None:
    """The number in a cgroup file, or None if it is missing, unreadable or "max"."""
    try:
        text = path.read_text().strip()
        return int(text) if text != "max" else None
    except (OSError, ValueError):
        return None


def container_limit(root: str = CGROUP) -> int | None:
    """The container's memory limit in bytes, or None for no limit or no cgroup files."""
    base = Path(root)
    if (base / "memory.max").exists():  # cgroup v2
        return read_number(base / "memory.max")
    limit = read_number(base / "memory" / "memory.limit_in_bytes")  # cgroup v1
    if limit is None or limit >= NO_LIMIT:
        return None
    return limit


def memory_used(root: str = CGROUP) -> int | None:
    """The container's memory use in bytes, or None if the cgroup files are missing."""
    base = Path(root)
    if (base / "memory.current").exists():  # cgroup v2
        return read_number(base / "memory.current")
    return read_number(base / "memory" / "memory.usage_in_bytes")  # cgroup v1


def default_backup_bytes(limit: int | None) -> int:
    """How many bytes of copies for other pods to hold when max_backup_bytes isn't set."""
    if limit is None:
        return DEFAULT_BACKUP_BYTES
    return int(limit * BACKUP_SHARE)


class MemoryWatch:
    """Tells if memory use is above `high_water` (a share of the container limit).

    The cgroup files are read at most once a second, so a burst of calls is cheap.
    """

    def __init__(self, clock, high_water: float, root: str = CGROUP) -> None:
        self.clock = clock
        self.high_water = high_water
        self.root = root
        self.checked_at: float | None = None
        self.share: float | None = None

    def used_share(self) -> float | None:
        """Memory use as a share of the limit (0.85 is 85%), or None if there is no limit."""
        now = self.clock.monotonic()
        if self.checked_at is None or now - self.checked_at >= CHECK_EVERY:
            self.checked_at = now
            limit = container_limit(self.root)
            used = memory_used(self.root)
            self.share = None if limit is None or used is None else used / limit
        return self.share

    def is_high(self) -> bool:
        share = self.used_share()
        return share is not None and share > self.high_water
