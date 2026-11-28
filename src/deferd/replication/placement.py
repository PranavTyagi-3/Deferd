"""Choosing which pod holds a job's backup copy.

Only ALIVE pods other than the owner are eligible (never a leaving one). Among them, prefer in
this order:

1. a different node from the owner: the copy must survive the owner's machine dying
2. a node not already holding a copy of this job, so several backups spread across nodes
3. a different zone
4. the most recently started pod: in a rolling update, the old pods are the next to go
5. the pod holding the fewest of our copies
6. member_id, so the choice is stable

A backup on the owner's own node is allowed when nothing else is alive (it still survives the
owner pod crashing), but it is "weak" and counted in deferd_weakly_placed_total.
"""

from collections.abc import Callable

from deferd.cluster.member import Member
from deferd.cluster.membership import MemberState, View


def choose_backups(
    owner: Member,
    view: View,
    count: int,
    exclude: set[str] | frozenset[str] = frozenset(),
    copies: Callable[[str], int] = lambda member_id: 0,
    avoid_nodes: set[str] | frozenset[str] = frozenset(),
) -> list[Member]:
    """Up to `count` backup candidates, best first. `copies(member_id)` is how many of our
    jobs that member already backs. `avoid_nodes` are nodes already holding a copy of this job;
    each pick's node is added to them, so the next pick prefers another node."""
    if count <= 0:
        return []
    remaining = [
        member
        for member, state in view.members.values()
        if state is MemberState.ALIVE
        and member.member_id != owner.member_id
        and member.member_id not in exclude
    ]
    used_nodes = set(avoid_nodes)

    def preference(member: Member):
        return (
            same_node(owner, member),
            member.node is not None and member.node in used_nodes,
            same_zone(owner, member),
            -member.started_at.timestamp(),
            copies(member.member_id),
            member.member_id,
        )

    chosen = []
    while remaining and len(chosen) < count:
        best = min(remaining, key=preference)
        remaining.remove(best)
        chosen.append(best)
        if best.node is not None:
            used_nodes.add(best.node)
    return chosen


def same_node(a: Member, b: Member) -> bool:
    return a.node is not None and a.node == b.node


def same_zone(a: Member, b: Member) -> bool:
    return a.zone is not None and a.zone == b.zone
