"""Index definitions for the jobs collection."""

from typing import Any

# (keys, options) pairs, created by MongoStore.connect().
INDEXES: list[tuple[list[tuple[str, int]], dict[str, Any]]] = [
    ([("app", 1), ("owner.member", 1), ("owner.incarnation", 1), ("state", 1)], {}),
    ([("app", 1), ("state", 1), ("purge_at_us", 1)], {}),
    # MongoDB deletes a finished job itself once its purge_at date has passed.
    ([("purge_at", 1)], {"expireAfterSeconds": 0}),
]
