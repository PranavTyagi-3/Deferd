"""The interface membership and replication use to talk to other pods.

Two implementations: TcpTransport for real clusters, and the simulated network in
deferd.testing.sim for tests.
"""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import timedelta
from uuid import UUID

from deferd.cluster.network.wire import Message


@dataclass(frozen=True, slots=True)
class Sender:
    member_id: str
    incarnation: UUID


# A handler gets the sender and the message. What it returns is sent back as the reply;
# None means no reply (a one-way message).
Handler = Callable[[Sender, Message], Awaitable[Message | None]]


class TransportError(Exception):
    """The peer is unknown, unreachable, or didn't reply in time."""


class Transport:
    async def start(self) -> None:
        raise NotImplementedError

    async def stop(self) -> None:
        raise NotImplementedError

    def set_peers(self, peers: dict[str, str]) -> None:
        """The current peers as {member_id: "host:port"}. Replaces the previous map."""
        raise NotImplementedError

    def reset(self, peer: str) -> None:
        """Drop the connection to `peer` and reconnect, keeping queued messages.

        Called when a peer is declared dead: after a network partition an open TCP connection
        can stay stuck long after the network heals.
        """
        raise NotImplementedError

    async def send(self, to: str, message: Message) -> None:
        """One-way. Raises TransportError if the message can't be queued for the peer."""
        raise NotImplementedError

    async def request(self, to: str, message: Message, timeout: timedelta) -> Message:
        """Send and wait for the reply. Raises TransportError on timeout or failure."""
        raise NotImplementedError

    def subscribe(self, message_type: type[Message], handler: Handler) -> None:
        raise NotImplementedError
