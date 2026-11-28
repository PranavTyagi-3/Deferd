"""Discovery conformance.

Subclass DiscoveryConformance in a Test... class and provide a `discovery` fixture that returns
a ready Discovery. Override the hooks your implementation supports:

- `expected_peers(discovery)`: the member_ids the first snapshot must list exactly.
- `remove_peer(discovery, member_id)`: make a peer go away (e.g. delete the fake pod). Return
  False if the implementation's peer list can't change; tests needing it are skipped.
- `interrupt(discovery)`: break the underlying watch (e.g. a simulated `410 Gone`). Return
  False if there's nothing to interrupt; tests needing it are skipped.
- `removable_peer(snapshot)`: which peer to remove; by default the first one that isn't self.
"""

from collections.abc import AsyncGenerator, AsyncIterator

import pytest

from deferd.cluster.discovery.base import Discovery, Peer

# How many snapshots to read while waiting for a change to show up.
MAX_SNAPSHOTS = 20


class DiscoveryConformance:
    # Hooks

    async def expected_peers(self, discovery: Discovery) -> set[str] | None:
        return None

    async def remove_peer(self, discovery: Discovery, member_id: str) -> bool:
        return False

    async def interrupt(self, discovery: Discovery) -> bool:
        return False

    def removable_peer(self, snapshot: list[Peer], self_id: str) -> str | None:
        others = sorted(p.member_id for p in snapshot if p.member_id != self_id)
        return others[0] if others else None

    # Tests

    async def test_self_info_is_complete(self, discovery: Discovery) -> None:
        me = await discovery.self_info()
        assert me.member_id, "member_id is empty"
        _assert_address(me)
        assert not me.leaving, "a starting process isn't leaving"

    async def test_first_snapshot_is_a_full_list(self, discovery: Discovery) -> None:
        it = discovery.watch()
        try:
            snapshot = await anext(it)
        finally:
            await _close(it)
        assert isinstance(snapshot, list)
        ids = [p.member_id for p in snapshot]
        assert len(ids) == len(set(ids)), f"duplicate peers in a snapshot: {ids}"
        for peer in snapshot:
            assert peer.member_id
            _assert_address(peer)
        expected = await self.expected_peers(discovery)
        if expected is not None:
            assert set(ids) == expected

    async def test_every_watch_starts_with_a_full_snapshot(self, discovery: Discovery) -> None:
        first, second = discovery.watch(), discovery.watch()
        try:
            a = await anext(first)
            b = await anext(second)
        finally:
            await _close(first)
            await _close(second)
        assert {p.member_id for p in a} == {p.member_id for p in b}

    async def test_removed_peer_disappears_from_the_next_snapshot(
        self, discovery: Discovery
    ) -> None:
        await self._check_removal(discovery, interrupt_first=False)

    async def test_watch_survives_interruptions(self, discovery: Discovery) -> None:
        await self._check_removal(discovery, interrupt_first=True)

    # Helpers

    async def _check_removal(self, discovery: Discovery, *, interrupt_first: bool) -> None:
        me = await discovery.self_info()
        it = discovery.watch()
        try:
            first = await anext(it)
            if interrupt_first and not await self.interrupt(discovery):
                pytest.skip("this discovery has nothing to interrupt")
            victim = self.removable_peer(first, me.member_id)
            if victim is None:
                pytest.skip("no peer other than self to remove")
            if not await self.remove_peer(discovery, victim):
                pytest.skip("this discovery's peer list can't change")
            for _ in range(MAX_SNAPSHOTS):
                snapshot = await anext(it)
                ids = {p.member_id for p in snapshot}
                if victim not in ids:
                    others = {p.member_id for p in first} - {victim}
                    assert others <= ids, f"snapshot lost unrelated peers: {others - ids}"
                    return
            pytest.fail(f"{victim} still listed after {MAX_SNAPSHOTS} snapshots")
        finally:
            await _close(it)


def _assert_address(peer: Peer) -> None:
    host, sep, port = peer.address.rpartition(":")
    assert sep and host and port.isdigit(), f"{peer.member_id}: bad address {peer.address!r}"
    assert 0 < int(port) < 65536


async def _close(it: AsyncIterator[list[Peer]]) -> None:
    if isinstance(it, AsyncGenerator):
        await it.aclose()
