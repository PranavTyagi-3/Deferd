"""Choosing which pod holds a job's backup copy.

Only ALIVE pods other than the owner are eligible (never a leaving one). Among them, prefer in
this order:

1. a different node from the owner: the copy must survive the owner's machine dying
2. a node not already holding a copy of this job, so several backups spread across nodes
3. a different zone
4. during a rollout only: a pod on the new revision, since the old pods are the next to go
5. the pod holding the fewest of our copies, so the load is spread
6. member_id, so the choice is stable

A rollout is in progress when the alive candidates and the owner have two or more different
revisions (the Kubernetes pod template hash). The new revision is the one of the most recently
started pod among them. Without revisions (static discovery) there is no rollout. Age alone is
not a rule: with one pod per node it would send every copy to the newest pod, and a pod that
crashes and restarts would get them all again.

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
    new_revision = rollout_revision(owner, remaining)

    def preference(member: Member):
        return (
            same_node(owner, member),
            member.node is not None and member.node in used_nodes,
            same_zone(owner, member),
            new_revision is not None and member.revision != new_revision,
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


def rollout_revision(owner: Member, candidates: list[Member]) -> str | None:
    """The new revision if a rollout is in progress, else None."""
    members = [owner, *candidates]
    revisions = {m.revision for m in members if m.revision is not None}
    if len(revisions) < 2:
        return None
    newest = max(members, key=lambda m: m.started_at)
    return newest.revision
