"""Key layout. Every key shares the hash tag `{deferd:<app_name>}`, so one app lives in one
Redis Cluster slot and Lua scripts can touch all its keys.
"""

from uuid import UUID


def prefix(app_name: str) -> str:
    """The start of every key of an app."""
    return f"{{deferd:{app_name}}}:"


def job_key(app_name: str, job_id: UUID) -> str:
    """`{deferd:<app_name>}:job:<id>`: a hash of job fields."""
    return f"{prefix(app_name)}job:{job_id}"


def owner_key(app_name: str, member: str, incarnation: UUID) -> str:
    """`{deferd:<app_name>}:owner:<member>:<incarnation>`: a set of job IDs."""
    return f"{prefix(app_name)}owner:{member}:{incarnation}"


def finished_key(app_name: str) -> str:
    """`{deferd:<app_name>}:finished`: a sorted set of finished job IDs, scored by purge time."""
    return f"{prefix(app_name)}finished"


def owners_key(app_name: str) -> str:
    """`{deferd:<app_name>}:owners`: a set of "member:incarnation" of owners that hold live jobs."""
    return f"{prefix(app_name)}owners"


def app_key(app_name: str) -> str:
    """`{deferd:<app_name>}:app`: a hash with the fingerprint, description and times of the
    application that uses this app_name."""
    return f"{prefix(app_name)}app"
