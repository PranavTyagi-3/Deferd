"""How a pod finds the other pods.

A discovery gives the full list of peers every time something changes (never a delta, so a
missed update is fixed by the next one). The list may include this pod itself.
"""

from collections.abc import AsyncIterator
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Peer:
    member_id: str
    address: str
    node: str | None = None
    zone: str | None = None
    revision: str | None = None  # which rollout the pod belongs to (Kubernetes)
    leaving: bool = False  # e.g. a pod with deletionTimestamp set


class Discovery:
    async def self_info(self) -> Peer:
        """This pod's own entry."""
        raise NotImplementedError

    async def fingerprint(self) -> str | None:
        """What tells this application from another one, or None if nothing reliable does.

        Used to stop two applications from sharing an app_name in one store.
        """
        return None

    async def description(self) -> str:
        """The application in words, for the message when two of them share an app_name."""
        return ""

    def watch(self) -> AsyncIterator[list[Peer]]:
        """Yield the full peer list on every change. Recover from errors; never end."""
        raise NotImplementedError
