"""Choosing the backup pod: the rules in replication/placement.py."""

from datetime import UTC, datetime, timedelta
from uuid import uuid4

from deferd.cluster.member import Member
from deferd.cluster.membership import MemberState, View
from deferd.replication.placement import choose_backups, same_node

T0 = datetime(2026, 1, 1, tzinfo=UTC)


def make_member(
    member_id: str,
    *,
    node: str | None = "node-a",
    zone: str | None = "zone-1",
    started_at: datetime = T0,
    revision: str | None = None,
) -> Member:
    return Member(
        member_id=member_id,
        incarnation=uuid4(),
        address=f"{member_id}:7000",
        node=node,
        zone=zone,
        started_at=started_at,
        protocol_version=1,
        revision=revision,
    )


def make_view(me: Member, *others: tuple[Member, MemberState]) -> View:
    """A view where `me` is ALIVE and listed, plus the given other members."""
    members: dict[str, tuple[Member, MemberState]] = {me.member_id: (me, MemberState.ALIVE)}
    for member, state in others:
        members[member.member_id] = (member, state)
    return View(me=me, members=members)


def ids(members: list[Member]) -> list[str]:
    return [m.member_id for m in members]


def test_different_node_preferred_over_same_node() -> None:
    owner = make_member("owner", node="node-a")
    same = make_member("same", node="node-a")
    other = make_member("other", node="node-b")
    view = make_view(owner, (same, MemberState.ALIVE), (other, MemberState.ALIVE))

    chosen = choose_backups(owner, view, 1, set())

    assert ids(chosen) == ["other"]


def test_same_node_chosen_when_only_option_and_is_weak() -> None:
    owner = make_member("owner", node="node-a")
    same = make_member("same", node="node-a")
    view = make_view(owner, (same, MemberState.ALIVE))

    chosen = choose_backups(owner, view, 1, set())

    assert ids(chosen) == ["same"]
    assert same_node(owner, chosen[0])


def test_is_weak_false_for_different_nodes() -> None:
    owner = make_member("owner", node="node-a")
    other = make_member("other", node="node-b")
    assert not same_node(owner, other)


def test_is_weak_false_when_nodes_unknown() -> None:
    owner = make_member("owner", node=None)
    other = make_member("other", node=None)
    assert not same_node(owner, other)


def test_non_alive_states_excluded() -> None:
    owner = make_member("owner", node="node-a")
    excluded_states = [
        MemberState.DISCOVERED,
        MemberState.JOINING,
        MemberState.SUSPECT,
        MemberState.DEAD,
        MemberState.LEAVING,
        MemberState.LEFT,
    ]
    others = [(make_member(f"m-{state.value}", node="node-b"), state) for state in excluded_states]
    alive = make_member("alive", node="node-c")
    view = make_view(owner, *others, (alive, MemberState.ALIVE))

    chosen = choose_backups(owner, view, 10, set())

    assert ids(chosen) == ["alive"]


def test_owner_never_returned() -> None:
    owner = make_member("owner", node="node-a")
    view = make_view(owner)

    assert choose_backups(owner, view, 3, set()) == []


def test_owner_excluded_by_member_id_not_identity() -> None:
    owner = make_member("owner", node="node-a")
    # A different Member object with the same member_id (a restarted incarnation).
    same_id_new_incarnation = make_member("owner", node="node-b")
    view = make_view(owner, (same_id_new_incarnation, MemberState.ALIVE))

    assert choose_backups(owner, view, 3, set()) == []


def test_exclude_never_returned() -> None:
    owner = make_member("owner")
    a = make_member("a", node="node-b")
    b = make_member("b", node="node-c")
    view = make_view(owner, (a, MemberState.ALIVE), (b, MemberState.ALIVE))

    chosen = choose_backups(owner, view, 5, {"a"})

    assert ids(chosen) == ["b"]


def test_different_zone_preferred_when_nodes_tie() -> None:
    owner = make_member("owner", node="node-a", zone="zone-1")
    same_zone = make_member("same-zone", node="node-b", zone="zone-1")
    other_zone = make_member("other-zone", node="node-c", zone="zone-2")
    view = make_view(owner, (same_zone, MemberState.ALIVE), (other_zone, MemberState.ALIVE))

    chosen = choose_backups(owner, view, 1, set())

    assert ids(chosen) == ["other-zone"]


def test_unknown_zone_is_not_same_zone() -> None:
    owner = make_member("owner", node="node-a", zone=None)
    unknown = make_member("unknown", node="node-b", zone=None)
    same = make_member("same", node="node-c", zone="zone-1")
    view = make_view(owner, (same, MemberState.ALIVE), (unknown, MemberState.ALIVE))

    # Both zones None is not "same zone", so the two tie and member_id decides.
    chosen = choose_backups(owner, view, 2, set())

    assert ids(chosen) == ["same", "unknown"]


def test_age_alone_is_not_a_rule_the_least_loaded_wins() -> None:
    # Was test_newer_member_preferred: the newest pod used to win every copy (a crash loop).
    owner = make_member("owner", node="node-a")
    older = make_member("older", node="node-b", started_at=T0)
    newer = make_member("newer", node="node-c", started_at=T0 + timedelta(hours=1))
    view = make_view(owner, (older, MemberState.ALIVE), (newer, MemberState.ALIVE))
    counts = {"older": 1, "newer": 5}

    chosen = choose_backups(owner, view, 1, set(), copies=lambda mid: counts[mid])

    assert ids(chosen) == ["older"]


def test_rollout_prefers_the_new_revision_over_fewer_copies() -> None:
    owner = make_member("owner", node="node-a", revision="old")
    old = make_member("old", node="node-b", revision="old")
    new = make_member("new", node="node-c", started_at=T0 + timedelta(hours=1), revision="new")
    view = make_view(owner, (old, MemberState.ALIVE), (new, MemberState.ALIVE))
    counts = {"old": 0, "new": 50}

    chosen = choose_backups(owner, view, 1, set(), copies=lambda mid: counts[mid])

    assert ids(chosen) == ["new"]


def test_rollout_among_new_revision_pods_the_least_loaded_wins() -> None:
    owner = make_member("owner", node="node-a", revision="old")
    new_1 = make_member("new-1", node="node-b", started_at=T0 + timedelta(hours=1), revision="new")
    new_2 = make_member("new-2", node="node-c", started_at=T0 + timedelta(hours=2), revision="new")
    view = make_view(owner, (new_1, MemberState.ALIVE), (new_2, MemberState.ALIVE))
    counts = {"new-1": 4, "new-2": 1}

    chosen = choose_backups(owner, view, 1, set(), copies=lambda mid: counts[mid])

    assert ids(chosen) == ["new-2"]


def test_rollout_is_seen_when_the_owner_is_on_the_new_revision() -> None:
    owner = make_member("owner", node="node-a", started_at=T0 + timedelta(hours=1), revision="new")
    old = make_member("old", node="node-b", revision="old")
    new = make_member("new", node="node-c", started_at=T0 + timedelta(minutes=30), revision="new")
    view = make_view(owner, (old, MemberState.ALIVE), (new, MemberState.ALIVE))
    counts = {"old": 0, "new": 9}

    chosen = choose_backups(owner, view, 1, set(), copies=lambda mid: counts[mid])

    assert ids(chosen) == ["new"]


def test_one_revision_is_not_a_rollout() -> None:
    owner = make_member("owner", node="node-a", revision="r1")
    older = make_member("older", node="node-b", revision="r1")
    newer = make_member("newer", node="node-c", started_at=T0 + timedelta(hours=1), revision="r1")
    view = make_view(owner, (older, MemberState.ALIVE), (newer, MemberState.ALIVE))
    counts = {"older": 0, "newer": 3}

    chosen = choose_backups(owner, view, 1, set(), copies=lambda mid: counts[mid])

    assert ids(chosen) == ["older"]


def test_no_revisions_is_not_a_rollout() -> None:
    owner = make_member("owner", node="node-a")
    older = make_member("older", node="node-b")
    newer = make_member("newer", node="node-c", started_at=T0 + timedelta(hours=1))
    view = make_view(owner, (older, MemberState.ALIVE), (newer, MemberState.ALIVE))
    counts = {"older": 0, "newer": 3}

    chosen = choose_backups(owner, view, 1, set(), copies=lambda mid: counts[mid])

    assert ids(chosen) == ["older"]


def test_a_dead_pod_on_another_revision_is_not_a_rollout() -> None:
    owner = make_member("owner", node="node-a", revision="r1")
    older = make_member("older", node="node-b", revision="r1")
    newer = make_member("newer", node="node-c", started_at=T0 + timedelta(hours=1), revision="r1")
    gone = make_member("gone", node="node-d", started_at=T0 + timedelta(hours=2), revision="r2")
    view = make_view(
        owner,
        (older, MemberState.ALIVE),
        (newer, MemberState.ALIVE),
        (gone, MemberState.DEAD),
    )
    counts = {"older": 0, "newer": 3}

    chosen = choose_backups(owner, view, 1, set(), copies=lambda mid: counts[mid])

    assert ids(chosen) == ["older"]


def test_node_still_outranks_the_new_revision() -> None:
    owner = make_member("owner", node="node-a", revision="old")
    old_other = make_member("old", node="node-b", revision="old")
    new_same = make_member("new", node="node-a", started_at=T0 + timedelta(hours=1), revision="new")
    view = make_view(owner, (old_other, MemberState.ALIVE), (new_same, MemberState.ALIVE))

    chosen = choose_backups(owner, view, 1, set())

    assert ids(chosen) == ["old"]


def test_node_outranks_age() -> None:
    owner = make_member("owner", node="node-a")
    old_other_node = make_member("old", node="node-b", started_at=T0)
    new_same_node = make_member("new", node="node-a", started_at=datetime(2030, 1, 1, tzinfo=UTC))
    view = make_view(owner, (old_other_node, MemberState.ALIVE), (new_same_node, MemberState.ALIVE))

    chosen = choose_backups(owner, view, 1, set())

    assert ids(chosen) == ["old"]


def test_fewer_copies_preferred() -> None:
    owner = make_member("owner", node="node-a")
    busy = make_member("busy", node="node-b")
    idle = make_member("idle", node="node-c")
    view = make_view(owner, (busy, MemberState.ALIVE), (idle, MemberState.ALIVE))
    counts = {"busy": 5, "idle": 1}

    chosen = choose_backups(owner, view, 1, set(), copies=lambda mid: counts[mid])

    assert ids(chosen) == ["idle"]


def test_copies_default_to_zero_so_member_id_decides() -> None:
    owner = make_member("owner", node="node-a")
    a = make_member("a", node="node-b")
    b = make_member("b", node="node-c")
    view = make_view(owner, (b, MemberState.ALIVE), (a, MemberState.ALIVE))

    chosen = choose_backups(owner, view, 2, set())

    assert ids(chosen) == ["a", "b"]


def test_deterministic_tie_break_on_member_id() -> None:
    owner = make_member("owner", node="node-a")
    members = [make_member(mid, node="node-b") for mid in ["m-3", "m-1", "m-2"]]
    view = make_view(owner, *[(m, MemberState.ALIVE) for m in members])

    first = ids(choose_backups(owner, view, 3, set()))
    second = ids(choose_backups(owner, view, 3, set()))

    assert first == second == ["m-1", "m-2", "m-3"]


def test_count_larger_than_eligible_returns_all_eligible() -> None:
    owner = make_member("owner", node="node-a")
    a = make_member("a", node="node-b")
    b = make_member("b", node="node-c")
    view = make_view(owner, (a, MemberState.ALIVE), (b, MemberState.SUSPECT))

    chosen = choose_backups(owner, view, 10, set())

    assert ids(chosen) == ["a"]


def test_no_eligible_members_returns_empty() -> None:
    owner = make_member("owner")
    suspect = make_member("suspect", node="node-b")
    view = make_view(owner, (suspect, MemberState.SUSPECT))

    assert choose_backups(owner, view, 1, set()) == []


def test_count_zero_returns_empty() -> None:
    owner = make_member("owner")
    a = make_member("a", node="node-b")
    view = make_view(owner, (a, MemberState.ALIVE))

    assert choose_backups(owner, view, 0, set()) == []


def test_none_nodes_are_not_same_node() -> None:
    owner = make_member("owner", node=None)
    unknown = make_member("unknown", node=None)
    view = make_view(owner, (unknown, MemberState.ALIVE))

    chosen = choose_backups(owner, view, 1, set())

    assert ids(chosen) == ["unknown"]
    assert not same_node(owner, chosen[0])


def test_unknown_candidate_node_is_not_same_node_as_known_owner() -> None:
    owner = make_member("owner", node="node-a")
    unknown = make_member("unknown", node=None)
    known_same = make_member("known-same", node="node-a")
    view = make_view(owner, (known_same, MemberState.ALIVE), (unknown, MemberState.ALIVE))

    chosen = choose_backups(owner, view, 1, set())

    assert ids(chosen) == ["unknown"]


def test_second_backup_avoids_node_of_first() -> None:
    owner = make_member("owner", node="node-a")
    b1 = make_member("b-1", node="node-b")
    b2 = make_member("b-2", node="node-b")
    c = make_member("c", node="node-c")
    view = make_view(
        owner, (b1, MemberState.ALIVE), (b2, MemberState.ALIVE), (c, MemberState.ALIVE)
    )

    chosen = choose_backups(owner, view, 2, set())

    assert ids(chosen) == ["b-1", "c"]


def test_avoid_nodes_skips_node_already_holding_a_copy() -> None:
    owner = make_member("owner", node="node-a")
    on_c = make_member("a", node="node-c")
    on_b = make_member("b", node="node-b")
    view = make_view(owner, (on_c, MemberState.ALIVE), (on_b, MemberState.ALIVE))

    chosen = choose_backups(owner, view, 1, set(), avoid_nodes={"node-c"})

    assert ids(chosen) == ["b"]


def test_all_candidates_on_one_node_still_returns_count() -> None:
    owner = make_member("owner", node="node-a")
    a = make_member("a", node="node-b")
    b = make_member("b", node="node-b")
    view = make_view(owner, (a, MemberState.ALIVE), (b, MemberState.ALIVE))

    chosen = choose_backups(owner, view, 2, set())

    assert ids(chosen) == ["a", "b"]


def test_members_without_node_are_never_penalised_by_used_nodes() -> None:
    owner = make_member("owner", node="node-a")
    a = make_member("a", node=None)
    b = make_member("b", node=None)
    c = make_member("c", node="node-c")
    view = make_view(owner, (a, MemberState.ALIVE), (b, MemberState.ALIVE), (c, MemberState.ALIVE))

    # A pick with no node must not mark None as used, so "b" is not pushed behind "c".
    chosen = choose_backups(owner, view, 2, set())

    assert ids(chosen) == ["a", "b"]
