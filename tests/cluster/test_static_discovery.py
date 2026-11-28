"""StaticDiscovery: a fixed peer list."""

import asyncio

import pytest

from deferd.cluster.discovery.base import Discovery, Peer
from deferd.cluster.discovery.static import StaticDiscovery
from deferd.errors import ConfigurationError
from deferd.testing import FakeClock
from deferd.testing.conformance.discovery import DiscoveryConformance

PEERS = {"node-a": "10.0.0.1:7946", "node-b": "10.0.0.2:7946", "node-c": "10.0.0.3:7946"}


class TestStaticDiscoveryConformance(DiscoveryConformance):
    @pytest.fixture
    def discovery(self) -> Discovery:
        return StaticDiscovery("node-a", PEERS, nodes={"node-a": "host-1"})

    async def expected_peers(self, discovery: Discovery) -> set[str] | None:
        return set(PEERS)


async def test_self_info_and_the_peer_list() -> None:
    d = StaticDiscovery("node-b", PEERS, nodes={"node-a": "host-1", "node-b": "host-2"})
    assert await d.self_info() == Peer("node-b", "10.0.0.2:7946", node="host-2")
    assert await anext(d.watch()) == [
        Peer("node-a", "10.0.0.1:7946", node="host-1"),
        Peer("node-b", "10.0.0.2:7946", node="host-2"),
        Peer("node-c", "10.0.0.3:7946"),
    ]


async def test_watch_waits_forever_after_the_first_list() -> None:
    clock = FakeClock()
    it = StaticDiscovery("node-a", PEERS).watch()
    await anext(it)
    second = asyncio.ensure_future(anext(it))
    await clock.advance(hours=24)
    assert not second.done()
    second.cancel()
    with pytest.raises(asyncio.CancelledError):
        await second


@pytest.mark.parametrize(
    ("self_id", "peers", "match"),
    [
        ("z", {"a": "h:1"}, "not in the peer list"),
        ("a", {"a": "h"}, "host:port"),
        ("a", {"a": "h:99999"}, "host:port"),
        ("a", {"a": ":1"}, "host:port"),
    ],
)
def test_bad_lists_are_refused(self_id: str, peers: dict[str, str], match: str) -> None:
    with pytest.raises(ConfigurationError, match=match):
        StaticDiscovery(self_id, peers)
