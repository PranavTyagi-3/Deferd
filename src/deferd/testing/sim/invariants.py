"""What must hold after every simulation scenario. check(cluster) returns a Report.

1. No lost jobs: every committed job finished, or some live member still holds it.
2. Final states are final: no run after a job finished on that member.
3. Limits: no attempt beyond max_attempts, nothing started after it expired.
4. Copy counts: each pending job has one owner and as many backups elsewhere as it wants; the
   store (if any) names the live member holding a persisted job as its owner.
5. Duplicate runs are counted by cause (at-least-once allows them; they aren't failures).

A loss is legitimate only when every copy the job's durability keeps was destroyed at once.
The harness records that at the moment of a kill or restart, with the reason; any other
missing job is an unexplained loss, i.e. a bug.
"""

from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import timedelta
from itertools import pairwise
from typing import TYPE_CHECKING
from uuid import UUID

from deferd.cluster.membership import MemberState
from deferd.jobs.durability import Durability
from deferd.jobs.job import is_final

if TYPE_CHECKING:
    from deferd.testing.sim.harness import Run, SimCluster


def policy_name(policy: Durability) -> str:
    """The preset name ("memory", "replicated", ...) of a policy, else its encoding."""
    for name in ("memory", "replicated", "persisted", "durable"):
        if Durability.parse(name) == policy:
            return name
    return policy.encode()


def copy_problems(cluster: "SimCluster") -> list[str]:
    """Every pending job has exactly one owner; one that wants R backups has at least
    min(R, other members available) and at most R, all on other members, matching the owner's
    version and index, and not on the owner's node (or two on one node) when a member on
    another node is available (otherwise it is weakly placed, which is allowed); a MEMORY one
    has no backup; and no copy is left without an owner."""
    problems: list[str] = []
    live = {sm.member_id: sm for sm in cluster.live()}
    owners = cluster.pending()
    for job_id, who in sorted(owners.items()):
        if len(who) != 1:
            problems.append(f"job {job_id}: {len(who)} owners ({', '.join(sorted(who))})")
            continue
        owner = live[who[0]]
        job = owner.node.engine.get(job_id)
        assert job is not None
        backups = cluster.backups_of(job_id)
        if job.durability.replicas == 0:
            if backups:
                problems.append(f"MEMORY job {job_id} has backup copies on {backups}")
            continue
        view = owner.node.membership.view()
        candidates = [
            mid
            for mid, (_, state) in view.members.items()
            if state is MemberState.ALIVE and mid in live and mid != owner.member_id
        ]
        if not candidates:
            continue  # nowhere to put a backup: it runs with one copy (under-replicated)
        wanted = job.durability.replicas
        if owner.member_id in backups:
            problems.append(f"job {job_id}: its backup is its owner {owner.member_id}")
            continue
        if not min(wanted, len(candidates)) <= len(backups) <= wanted:
            problems.append(
                f"job {job_id} (owner {owner.member_id}): {len(backups)} backups {backups}, "
                f"wants {wanted}"
            )
            continue
        indexed = owner.node.replication.backups_of(job_id)
        if sorted(indexed) != sorted(backups):
            problems.append(
                f"job {job_id}: owner {owner.member_id} lists backups {sorted(indexed)}, "
                f"copies are on {sorted(backups)}"
            )
        for backup_id in backups:
            backup = live[backup_id]
            copy = backup.node.replication.backups.get(job_id)
            if copy is None:
                continue
            if copy.job.version != job.version or copy.job.state != job.state:
                problems.append(
                    f"job {job_id}: backup {backup_id} holds v{copy.job.version} "
                    f"{copy.job.state.value}, owner {owner.member_id} has v{job.version} "
                    f"{job.state.value}"
                )
            if copy.owner[0] != owner.member_id:
                problems.append(
                    f"job {job_id}: backup {backup_id} thinks {copy.owner[0]} owns it, "
                    f"but {owner.member_id} does"
                )
            if owner.node_name is not None and backup.node_name == owner.node_name:
                elsewhere = [m for m in candidates if live[m].node_name != owner.node_name]
                if elsewhere:
                    problems.append(
                        f"job {job_id}: backup {backup_id} on the owner's node "
                        f"{owner.node_name} though {', '.join(sorted(elsewhere))} are elsewhere"
                    )
        # Two backups on one node while a member on a node holding no copy was available.
        used = {live[m].node_name for m in backups} | {owner.node_name}
        unused = [m for m in candidates if live[m].node_name not in used]
        by_node: dict[str | None, list[str]] = defaultdict(list)
        for backup_id in backups:
            by_node[live[backup_id].node_name].append(backup_id)
        for node_name, together in sorted(by_node.items(), key=str):
            if node_name is not None and len(together) > 1 and unused:
                problems.append(
                    f"job {job_id}: backups {', '.join(sorted(together))} share node "
                    f"{node_name} though {', '.join(sorted(unused))} are on unused nodes"
                )
    if cluster.store is not None:
        for job_id, who in sorted(owners.items()):
            stored = cluster.store.jobs.get(job_id)
            if stored is None or is_final(stored.state) or len(who) != 1:
                continue
            if stored.owner_member != who[0]:
                problems.append(
                    f"job {job_id}: held by {who[0]}, but the store says {stored.owner_member}"
                )
    for sm in live.values():
        for copy in sm.node.replication.backups.all():
            if copy.job.id not in owners:
                kind = "finished" if cluster.recorder.is_final(copy.job.id) else "unowned"
                problems.append(
                    f"{kind} job {copy.job.id}: stray copy on {sm.member_id} (from {copy.owner[0]})"
                )
    return problems


@dataclass(slots=True)
class Report:
    seed: int
    committed: Counter[str] = field(default_factory=Counter[str])  # by policy
    refused: int = 0
    finished: int = 0
    pending: int = 0
    runs: int = 0
    lost: dict[UUID, str] = field(default_factory=dict[UUID, str])  # unexplained: a bug
    destroyed: dict[UUID, str] = field(default_factory=dict[UUID, str])  # every copy killed
    dropped_in_shutdown: dict[UUID, str] = field(default_factory=dict[UUID, str])
    stuck: list[str] = field(default_factory=list[str])  # due long ago, never finished
    final_violations: list[str] = field(default_factory=list[str])
    limit_violations: list[str] = field(default_factory=list[str])
    copy_problems: list[str] = field(default_factory=list[str])
    phantom_runs: list[str] = field(default_factory=list[str])  # runs of uncommitted jobs
    duplicates: Counter[str] = field(default_factory=Counter[str])  # by cause
    max_handoffs: int = 0
    max_lateness: float = 0.0  # seconds from due to first start, over all jobs
    p50_lateness: float = 0.0

    @property
    def duplicate_total(self) -> int:
        return sum(self.duplicates.values())

    @property
    def lost_by_policy(self) -> Counter[str]:
        return Counter(reason.split(" ", 1)[0] for reason in self.destroyed.values())

    def problems(self) -> list[str]:
        """Every violated invariant (empty: the scenario held every guarantee)."""
        out: list[str] = []
        out += [f"lost without a reason: {j} ({why})" for j, why in self.lost.items()]
        out += [f"stuck: {s}" for s in self.stuck]
        out += [f"final state: {v}" for v in self.final_violations]
        out += [f"limit: {v}" for v in self.limit_violations]
        out += [f"copies: {p}" for p in self.copy_problems]
        out += [f"phantom run: {p}" for p in self.phantom_runs]
        return out

    def summary(self) -> str:
        committed = ", ".join(f"{n} {p}" for p, n in sorted(self.committed.items())) or "none"
        dups = ", ".join(f"{n} {c}" for c, n in self.duplicates.most_common()) or "none"
        lost = ", ".join(f"{n} {p}" for p, n in sorted(self.lost_by_policy.items())) or "none"
        return (
            f"seed {self.seed}: committed {committed}; refused {self.refused}; "
            f"finished {self.finished}; pending {self.pending}; runs {self.runs}; "
            f"destroyed (reported) {lost}; dropped in shutdown {len(self.dropped_in_shutdown)}; "
            f"unexplained losses {len(self.lost)}; duplicates {self.duplicate_total} ({dups}); "
            f"max handoffs {self.max_handoffs}; lateness p50 {self.p50_lateness:.2f}s "
            f"max {self.max_lateness:.2f}s"
        )

    def assert_ok(
        self,
        *,
        max_duplicates: int | None = None,
        allow_destroyed: bool = False,
        allow_dropped: bool = False,
    ) -> None:
        """Raise AssertionError (with the seed and a summary) on any violation, or on
        duplicates/legitimate losses the scenario doesn't allow."""
        problems = self.problems()
        if max_duplicates is not None and self.duplicate_total > max_duplicates:
            problems.append(f"{self.duplicate_total} duplicates (at most {max_duplicates})")
        if not allow_destroyed and self.destroyed:
            problems.append(f"{len(self.destroyed)} jobs lost with every copy")
        if not allow_dropped and self.dropped_in_shutdown:
            problems.append(f"{len(self.dropped_in_shutdown)} jobs dropped by a shutdown")
        if problems:
            shown = "\n  ".join(problems[:20])
            more = f"\n  ... and {len(problems) - 20} more" if len(problems) > 20 else ""
            raise AssertionError(f"{self.summary()}\n  {shown}{more}")


def check(
    cluster: "SimCluster", *, settled: bool = True, stuck_after: timedelta | None = None
) -> Report:
    """Check every invariant. `settled`: the scenario let the system settle, so copy counts
    must be right. `stuck_after`: a job due longer ago than this that hasn't finished and
    is still held somewhere is reported as stuck (None: don't check)."""
    rec = cluster.recorder
    now = cluster.clock.now()
    report = Report(seed=cluster.seed, refused=rec.refused, runs=len(rec.runs))
    runs_by_job: dict[UUID, list[Run]] = defaultdict(list)
    for run in rec.runs:
        runs_by_job[run.job_id].append(run)

    # 1. No lost jobs.
    for job_id, info in rec.committed.items():
        report.committed[policy_name(info.durability)] += 1
        if rec.is_final(job_id):
            report.finished += 1
        elif cluster.holders_of(job_id) or cluster.in_store(job_id):
            report.pending += 1
            if stuck_after is not None and info.due_at + stuck_after < now:
                report.stuck.append(f"{job_id} due {info.due_at:%H:%M:%S}, not finished")
        elif job_id in rec.destroyed:
            report.destroyed[job_id] = rec.destroyed[job_id]
        elif job_id in rec.dropped_in_shutdown:
            report.dropped_in_shutdown[job_id] = rec.dropped_in_shutdown[job_id]
        else:
            ran = runs_by_job.get(job_id, [])
            report.lost[job_id] = (
                f"{policy_name(info.durability)}, scheduled on {info.member}, "
                f"{len(ran)} run(s), no copy left"
            )

    for job_id, runs in runs_by_job.items():
        if job_id not in rec.committed:
            report.phantom_runs.append(f"{job_id} ran on {runs[0].member} but was never committed")

    # 2. Final states are final.
    for job_id, finals in rec.finals.items():
        states = {f.state for f in finals}
        if len(states) > 1:
            report.final_violations.append(f"{job_id} reached different final states {states}")
        for final in finals:
            for run in runs_by_job.get(job_id, []):
                if (run.member, run.incarnation) != (final.member, final.incarnation):
                    continue
                if run.started_at >= final.at and (
                    run.finished_at is None or run.finished_at > final.at
                ):
                    report.final_violations.append(
                        f"{job_id} ran on {run.member} at {run.started_at:%H:%M:%S} after it "
                        f"was {final.state} there at {final.at:%H:%M:%S}"
                    )

    # 3. Limits respected.
    for job_id, runs in runs_by_job.items():
        info = rec.committed.get(job_id)
        if info is None:
            continue
        per_owner: Counter[tuple[str, UUID]] = Counter()
        for run in runs:
            if run.attempt > info.max_attempts:
                report.limit_violations.append(
                    f"{job_id}: attempt {run.attempt} > max_attempts {info.max_attempts}"
                )
            if run.outcome not in ("cancelled", "interrupted"):
                per_owner[(run.member, run.incarnation)] += 1
            if info.expires_at is not None and run.started_at > info.expires_at:
                report.limit_violations.append(
                    f"{job_id}: started at {run.started_at:%H:%M:%S} on {run.member}, after "
                    f"it expired at {info.expires_at:%H:%M:%S}"
                )
        for (member, _), count in per_owner.items():
            if count > info.max_attempts:
                report.limit_violations.append(
                    f"{job_id}: {count} attempts on {member} (max_attempts {info.max_attempts})"
                )

    # 4. Copy counts restored.
    if settled:
        report.copy_problems = copy_problems(cluster)

    # 5. Duplicates, by cause.
    lateness: list[float] = []
    for job_id, runs in runs_by_job.items():
        info = rec.committed.get(job_id)
        if info is not None and runs:
            lateness.append(max((runs[0].started_at - info.due_at).total_seconds(), 0.0))
        by_attempt: dict[int, list[Run]] = defaultdict(list)
        for run in runs:
            by_attempt[run.attempt].append(run)
        first_final = min((f.at for f in rec.finals.get(job_id, [])), default=None)
        for group in by_attempt.values():
            for prev, run in pairwise(group):
                report.duplicates[_cause(prev, run, first_final is not None)] += 1
        # An owner that died mid-run uses up that attempt, so the re-run has the next number,
        # but the handler still ran twice.
        for prev, run in pairwise(sorted(runs, key=lambda r: r.started_at)):
            if prev.outcome == "interrupted" and run.attempt == prev.attempt + 1:
                report.duplicates[_cause(prev, run, first_final is not None)] += 1
    if lateness:
        lateness.sort()
        report.max_lateness = lateness[-1]
        report.p50_lateness = lateness[len(lateness) // 2]
    report.max_handoffs = max(rec.handoffs.values(), default=0)
    return report


def _cause(prev: "Run", run: "Run", finished: bool) -> str:
    """Why `run` repeated `prev` (the same attempt, or the one after an interrupted attempt)."""
    if (prev.member, prev.incarnation) == (run.member, run.incarnation):
        kind = "re-run by the same member"
    elif prev.finished_at is None or prev.finished_at > run.started_at:
        kind = "ran on two members at once"
    elif prev.outcome == "interrupted":
        kind = "owner died mid-job; re-run by the new owner"
    elif prev.outcome == "cancelled":
        kind = "cancelled by shutdown; re-run by the new owner"
    elif finished:
        kind = "re-run after it finished (final state never reached the backup)"
    else:
        kind = "re-run after an attempt elsewhere"
    if run.faults:
        kind += f" [{', '.join(sorted(run.faults))}]"
    return kind
