"""A fixed peer list, for local development, Docker Compose, VMs and tests.

Configured with DEFERD_SELF_ID, DEFERD_PEERS=a=10.0.0.1:7946,b=10.0.0.2:7946 and optionally
DEFERD_NODES=a=host-1,b=host-2 (see config.py). The list never changes.
"""

import asyncio
from collections.abc import AsyncIterator

from deferd.cluster.discovery.base import Discovery, Peer
from deferd.errors import ConfigurationError


class StaticDiscovery(Discovery):
    def __init__(self, self_id: str, peers: dict[str, str], nodes: dict[str, str] | None = None):
        if self_id not in peers:
            listed = ", ".join(sorted(peers)) or "empty"
            raise ConfigurationError(
                f"static discovery: {self_id!r} is not in the peer list ({listed})"
            )
        for member_id, address in peers.items():
            host, _, port = address.rpartition(":")
            if not host or not port.isdigit() or not 0 < int(port) < 65536:
                raise ConfigurationError(
                    f"static discovery: peer {member_id!r} has address {address!r}; "
                    "expected host:port"
                )
        self.self_id = self_id
        self.peers = dict(peers)
        self.nodes = dict(nodes or {})

    def peer(self, member_id: str) -> Peer:
        return Peer(member_id, self.peers[member_id], node=self.nodes.get(member_id))

    async def self_info(self) -> Peer:
        return self.peer(self.self_id)

    async def watch(self) -> AsyncIterator[list[Peer]]:
        yield [self.peer(member_id) for member_id in sorted(self.peers)]
        # Nothing ever changes: wait here until the caller stops watching.
        await asyncio.get_running_loop().create_future()
