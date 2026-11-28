"""Membership over an in-memory loopback transport, on a FakeClock."""

from collections.abc import AsyncIterator
from datetime import timedelta
from uuid import UUID

import pytest

from deferd.cluster.discovery.base import Peer
from deferd.cluster.member import Member
from deferd.cluster.membership import (
    EventKind,
    Heartbeat,
    Membership,
    MembershipEvent,
    MemberState,
)
from deferd.cluster.network import wire
from deferd.testing import FakeClock
from tests.cluster.loopback import Cluster

ABC = ["a", "b", "c"]


@pytest.fixture
async def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
async def cluster(clock: FakeClock) -> AsyncIterator[Cluster]:
    c = Cluster(clock, ABC)
    yield c
    await c.close()


async def advance_to(clock: FakeClock, seconds: float) -> None:
    """Move to `seconds` after the clock's start."""
    await clock.advance(timedelta(seconds=seconds - clock.monotonic()))


# convergence


@pytest.mark.parametrize("n", [3, 4, 5])
async def test_members_converge_to_the_same_alive_view(clock: FakeClock, n: int) -> None:
    ids = [f"m{i}" for i in range(n)]
    cluster = Cluster(clock, ids)
    try:
        await cluster.start()
        await advance_to(clock, 2)
        for node in cluster.live():
            view = node.membership.view()
            assert view.me.member_id == node.id
            assert node.id not in view.members
            assert {m.member_id for m in view.alive()} == set(ids) - {node.id}
            for mid in set(ids) - {node.id}:
                member = view.members[mid][0]
                assert member == cluster.nodes[mid].member  # full info learned from messages
                assert node.kinds(mid) == ["joined"]
            assert node.membership.joined
    finally:
        await cluster.close()


async def test_joined_quickly_when_every_peer_answers(cluster: Cluster, clock: FakeClock) -> None:
    await cluster.start()
    await clock.advance(timedelta(milliseconds=100))
    assert all(n.membership.joined for n in cluster.live())


async def test_view_is_a_snapshot(cluster: Cluster, clock: FakeClock) -> None:
    await cluster.start()
    await advance_to(clock, 1)
    a = cluster.nodes["a"].membership
    view = a.view()
    view.members.clear()
    assert set(a.view().members) == {"b", "c"}


async def test_discovered_peers_show_as_placeholders_until_heard_from(clock: FakeClock) -> None:
    cluster = Cluster(clock, ["a", "b"])
    try:
        cluster.network.down.add("b")
        await cluster.start("a")
        view = cluster.nodes["a"].membership.view()
        assert view.state_of("b") is MemberState.JOINING
        assert view.alive() == []
        await advance_to(clock, 11)  # join request timed out
        assert cluster.nodes["a"].state_of("b") is MemberState.DISCOVERED
        await cluster.start("b")
        await advance_to(clock, 13)
        assert cluster.nodes["a"].state_of("b") is MemberState.ALIVE
        assert cluster.nodes["b"].state_of("a") is MemberState.ALIVE
    finally:
        await cluster.close()


# failure


async def test_killed_member_is_suspect_after_3s_and_dead_after_15s(
    cluster: Cluster, clock: FakeClock
) -> None:
    await cluster.start()
    await advance_to(clock, 5.5)
    await cluster.kill("c")  # last heartbeat sent at 5.0
    await advance_to(clock, 7.5)
    assert cluster.nodes["a"].state_of("c") is MemberState.ALIVE
    await advance_to(clock, 9.5)
    for mid in "ab":
        assert cluster.nodes[mid].state_of("c") is MemberState.SUSPECT
    assert "c" not in {m.member_id for m in cluster.nodes["a"].membership.view().alive()}
    await advance_to(clock, 19.5)
    assert cluster.nodes["a"].state_of("c") is MemberState.SUSPECT
    await advance_to(clock, 21.5)
    for mid in "ab":
        node = cluster.nodes[mid]
        assert node.state_of("c") is MemberState.DEAD
        assert node.kinds("c") == ["joined", "suspected", "failed"]
        assert node.state_of({"a": "b", "b": "a"}[mid]) is MemberState.ALIVE


async def test_dead_member_gets_a_fresh_connection(cluster: Cluster, clock: FakeClock) -> None:
    """Declaring a member dead resets its transport link: after a partition, an open TCP
    connection can stay stalled long after the network heals (found on a kind cluster).
    Suspicion alone doesn't: a slow peer's requests in flight must survive (also found there)."""
    await cluster.start()
    await advance_to(clock, 5.5)
    await cluster.kill("c")
    await advance_to(clock, 9.5)
    assert cluster.nodes["a"].state_of("c") is MemberState.SUSPECT
    assert cluster.network.endpoints["a"].resets == []
    await advance_to(clock, 21.5)
    resets = cluster.network.endpoints["a"].resets
    assert resets == ["c"]


async def test_paused_member_returns_to_alive(cluster: Cluster, clock: FakeClock) -> None:
    await cluster.start()
    await advance_to(clock, 5.5)
    cluster.freeze("c")
    await advance_to(clock, 10.5)
    assert cluster.nodes["a"].state_of("c") is MemberState.SUSPECT
    cluster.nodes["c"].lag.value = timedelta(seconds=5)
    cluster.unfreeze("c")
    await advance_to(clock, 12.5)
    for mid in "ab":
        node = cluster.nodes[mid]
        assert node.state_of("c") is MemberState.ALIVE
        assert node.kinds("c") == ["joined", "suspected", "joined"]
    c = cluster.nodes["c"]
    assert [e.kind for e in c.events] == [EventKind.JOINED, EventKind.JOINED]  # blamed no one
    assert {m.member_id for m in c.membership.view().alive()} == {"a", "b"}


async def test_frozen_member_does_not_blame_others(cluster: Cluster, clock: FakeClock) -> None:
    await cluster.start()
    await advance_to(clock, 5.5)
    a = cluster.nodes["a"]
    cluster.freeze("a")
    await advance_to(clock, 25.5)  # frozen well past the dead timeout
    a.lag.value = timedelta(seconds=20)  # what the watchdog reports after the pause
    cluster.unfreeze("a")
    await advance_to(clock, 30.5)
    assert a.kinds("b") == ["joined"]
    assert a.kinds("c") == ["joined"]
    assert {m.member_id for m in a.membership.view().alive()} == {"b", "c"}
    # The others were right to fail a, and take it back once it speaks again.
    assert cluster.nodes["b"].kinds("a") == ["joined", "suspected", "failed", "joined"]


async def test_frozen_member_without_lag_check_would_blame_others(
    cluster: Cluster, clock: FakeClock
) -> None:
    await cluster.start()
    await advance_to(clock, 5.5)
    a = cluster.nodes["a"]
    cluster.freeze("a")
    await advance_to(clock, 25.5)
    cluster.unfreeze("a")  # lag stays 0: a believes it was running all along
    await advance_to(clock, 30.5)
    assert "failed" in a.kinds("b")


async def test_connection_refused_makes_a_member_suspect(
    cluster: Cluster, clock: FakeClock
) -> None:
    await cluster.start()
    await advance_to(clock, 2.5)
    await cluster.kill("c")  # its port is closed: connecting is refused
    cluster.network.refusing.add("c")
    await advance_to(clock, 3.5)  # only 1.5 s of silence, but the refusal is enough
    assert cluster.nodes["a"].state_of("c") is MemberState.SUSPECT
    cluster.network.refusing.discard("c")
    await cluster.start("c")
    await advance_to(clock, 5.5)
    assert cluster.nodes["a"].state_of("c") is MemberState.ALIVE


async def test_a_suspicion_hint_lasts_until_the_next_heartbeat(
    cluster: Cluster, clock: FakeClock
) -> None:
    await cluster.start()
    await advance_to(clock, 2.5)
    a = cluster.nodes["a"]
    a.membership.suspect("c")  # e.g. Kubernetes reports c's node as not ready
    assert a.state_of("c") is MemberState.SUSPECT
    await advance_to(clock, 3.5)
    assert a.state_of("c") is MemberState.ALIVE
    a.membership.suspect("nobody")  # unknown members are ignored


# restarts


async def test_restart_with_new_incarnation_is_restarted_never_two_members(
    cluster: Cluster, clock: FakeClock
) -> None:
    await cluster.start()
    await advance_to(clock, 5.5)
    old = (await cluster.kill("c")).member
    await advance_to(clock, 7.5)
    await cluster.start("c")
    new = cluster.nodes["c"].member
    assert new.incarnation != old.incarnation
    await advance_to(clock, 9.5)
    for mid in "ab":
        node = cluster.nodes[mid]
        view = node.membership.view()
        assert view.members["c"] == (new, MemberState.ALIVE)
        assert len([m for m in view.alive() if m.member_id == "c"]) == 1
        restarted = [e for e in node.events if e.kind is EventKind.RESTARTED]
        assert restarted == [MembershipEvent(EventKind.RESTARTED, new, previous=old)]
        assert "failed" not in node.kinds("c")

    # A late heartbeat from the old incarnation changes nothing.
    a = cluster.nodes["a"]
    before = list(a.events)
    stale = Heartbeat(old.to_dict())
    cluster.network.spawn(cluster.network.deliver(cluster.nodes["c"].transport.me, "a", stale))
    await clock.advance(timedelta(milliseconds=10))
    assert a.events == before
    assert a.membership.view().members["c"][0].incarnation == new.incarnation


async def test_restart_after_being_declared_dead(cluster: Cluster, clock: FakeClock) -> None:
    await cluster.start()
    await advance_to(clock, 1.5)
    old = (await cluster.kill("c")).member
    await advance_to(clock, 20)
    assert cluster.nodes["a"].state_of("c") is MemberState.DEAD
    await cluster.start("c")
    await advance_to(clock, 21.5)
    a = cluster.nodes["a"]
    assert a.state_of("c") is MemberState.ALIVE
    assert a.events[-1] == MembershipEvent(
        EventKind.RESTARTED, cluster.nodes["c"].member, previous=old
    )


# leaving


async def test_leaving_member_is_never_eligible_then_left_after_removal(
    cluster: Cluster, clock: FakeClock
) -> None:
    await cluster.start()
    await advance_to(clock, 2.5)
    await cluster.nodes["c"].membership.announce_leaving()
    await clock.advance(timedelta(milliseconds=100))
    for mid in "ab":
        assert cluster.nodes[mid].state_of("c") is MemberState.LEAVING
    await advance_to(clock, 8.5)  # heartbeats keep coming; still leaving, never alive again
    for mid in "ab":
        node = cluster.nodes[mid]
        assert node.state_of("c") is MemberState.LEAVING
        assert "c" not in {m.member_id for m in node.membership.view().alive()}
        assert node.kinds("c") == ["joined", "leaving"]

    await cluster.kill("c")
    del cluster.peers["c"]
    cluster.publish_peers()
    await clock.settle()
    for mid in "ab":
        node = cluster.nodes[mid]
        assert node.kinds("c") == ["joined", "leaving", "left"]
        assert "c" not in node.membership.view().members
        assert node.transport.peers.keys() == {"ab".replace(mid, "")}


async def test_late_joiner_learns_leaving_from_heartbeats(clock: FakeClock) -> None:
    cluster = Cluster(clock, ABC)
    try:
        await cluster.start("a", "b")
        await advance_to(clock, 1.5)
        await cluster.nodes["b"].membership.announce_leaving()
        await cluster.start("c")
        await advance_to(clock, 3.5)
        assert cluster.nodes["c"].state_of("b") is MemberState.LEAVING
        assert cluster.nodes["c"].state_of("a") is MemberState.ALIVE
    finally:
        await cluster.close()


async def test_discovery_leaving_flag_marks_member_leaving(
    cluster: Cluster, clock: FakeClock
) -> None:
    await cluster.start()
    await advance_to(clock, 1.5)
    peer = cluster.peers["c"]
    cluster.peers["c"] = Peer(peer.member_id, peer.address, peer.node, leaving=True)
    cluster.publish_peers()
    await clock.settle()
    assert cluster.nodes["a"].state_of("c") is MemberState.LEAVING


async def test_a_leaving_member_that_goes_silent_is_left(
    cluster: Cluster, clock: FakeClock
) -> None:
    await cluster.start()
    await advance_to(clock, 1.5)
    a = cluster.nodes["a"]
    peer = cluster.peers["c"]
    cluster.peers["c"] = Peer(peer.member_id, peer.address, peer.node, leaving=True)
    cluster.publish_peers()  # deletionTimestamp set
    await clock.settle()
    assert a.state_of("c") is MemberState.LEAVING
    cluster.peers["c"] = peer
    await cluster.kill("c")
    await advance_to(clock, 20)  # silent until the dead timeout while leaving: left
    assert a.kinds("c") == ["joined", "leaving", "left"]
    cluster.publish_peers()
    await cluster.start("c")  # the same pod name, a new process
    await advance_to(clock, 21.5)
    assert a.state_of("c") is MemberState.ALIVE
    assert a.kinds("c")[-1] == "restarted"


async def test_member_removed_without_leaving_is_failed(cluster: Cluster, clock: FakeClock) -> None:
    await cluster.start()
    await advance_to(clock, 1.5)
    del cluster.peers["c"]
    cluster.publish_peers()
    await clock.settle()
    a = cluster.nodes["a"]
    assert a.kinds("c") == ["joined", "failed"]
    assert "c" not in a.membership.view().members


# joining


async def test_wait_joined_returns_after_timeout_when_a_peer_never_answers(
    clock: FakeClock,
) -> None:
    cluster = Cluster(clock, ["a", "b", "c", "d"])
    try:
        cluster.network.down.add("d")  # listed, never started: requests vanish
        await cluster.start("a", "b", "c")
        await advance_to(clock, 9.9)
        assert not cluster.nodes["a"].membership.joined
        await advance_to(clock, 10.1)
        for mid in "abc":
            m = cluster.nodes[mid].membership
            assert m.joined
            await m.wait_joined()
            assert m.view().state_of("d") is MemberState.DISCOVERED
    finally:
        await cluster.close()


async def test_wait_joined_returns_early_when_attempts_fail_fast(clock: FakeClock) -> None:
    cluster = Cluster(clock, ["a", "b"])
    try:
        cluster.network.refusing.add("b")
        cluster.network.down.add("b")
        await cluster.start("a")
        await clock.advance(timedelta(milliseconds=100))
        assert cluster.nodes["a"].membership.joined
    finally:
        await cluster.close()


# events and messages


async def test_listeners_called_in_order_and_isolated(cluster: Cluster, clock: FakeClock) -> None:
    calls: list[str] = []

    def broken(event: MembershipEvent) -> None:
        calls.append(f"broken:{event.member.member_id}")
        raise RuntimeError("boom")

    def good(event: MembershipEvent) -> None:
        calls.append(f"good:{event.member.member_id}")

    cluster.build("a")
    a = cluster.nodes["a"].membership
    a.subscribe(broken)
    a.subscribe(good)
    await a.start()
    await cluster.start("b", "c")
    await advance_to(clock, 1.5)
    assert sorted(calls) == ["broken:b", "broken:c", "good:b", "good:c"]
    assert calls.index("broken:b") < calls.index("good:b")


def test_message_types_are_registered() -> None:
    for name in ("cluster.heartbeat", "cluster.join", "cluster.join_reply", "cluster.leaving"):
        assert name in wire.MESSAGES


def test_suspect_after_must_not_exceed_dead_after(cluster: Cluster) -> None:
    node = cluster.build("a")
    with pytest.raises(ValueError):
        Membership(
            node.member,
            node.discovery,
            node.transport,
            node.clock,
            suspect_after=timedelta(seconds=5),
            dead_after=timedelta(seconds=1),
        )


def test_member_info_round_trips(clock: FakeClock) -> None:
    member = Member(
        member_id="a",
        incarnation=UUID(int=7),
        address="10.0.0.1:7946",
        node="host-1",
        zone="z1",
        started_at=clock.now(),
        protocol_version=1,
        labels={"version": "1.2", "tier": "x=y"},
    )
    assert Member.from_dict(Heartbeat(member.to_dict()).member) == member
