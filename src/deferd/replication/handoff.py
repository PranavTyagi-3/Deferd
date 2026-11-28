"""Graceful shutdown: give our jobs to other pods before exiting.

Runs after membership announced we are leaving (nobody picks us as a backup any more) and the
scheduler stopped accepting jobs:

1. Take every pending job out of the engine and send it in HANDOFF batches: to the job's
   best-ranked backup that is alive, otherwise (MEMORY jobs, or a lost backup) to a pod that isn't
   leaving. The receiver becomes the owner and finds a new backup. Running jobs stay: they
   finish here and their final state is pushed as usual.
2. A batch nobody accepted in time goes back into our engine, so a REPLICATED job can still be
   taken over through its backup. No job is dropped silently.
3. Send RELEASE_BACKUP for every job we back, so the owners find new backups, and drop those
   copies.

Up to 3 passes: a job we took over during a pass is handed off by the next one. Everything
stops at `deadline`.
"""

import asyncio
import logging
from dataclasses import dataclass
from datetime import datetime, timedelta

from deferd import metrics as m
from deferd.cluster.membership import MemberState
from deferd.cluster.network.base import TransportError
from deferd.jobs.job import Job, is_final
from deferd.replication.messages import Ack, Handoff, ReleaseBackup, batches, job_bytes
from deferd.replication.owner import snapshot

log = logging.getLogger("deferd.replication.handoff")

PASSES = 3


@dataclass(slots=True)
class HandoffReport:
    handed_off: int = 0  # jobs another pod owns now
    memory_jobs: int = 0  # of those, MEMORY jobs (no backup)
    readopted: int = 0  # nobody took them in time; still ours
    still_running: int = 0  # running here; they finish and push their final state
    backups_released: int = 0  # copies released back to their owners


async def hand_off(rep, deadline: datetime) -> HandoffReport:
    report = HandoffReport()
    for _ in range(PASSES):
        released = []  # (job, its backups: member -> rank)
        for job in rep.engine.owned():
            if is_final(job.state):
                continue
            ranks = dict(rep.replicator.backups.get(job.id, {}))
            job = rep.engine.release(job.id)
            if job is not None:
                released.append((snapshot(job), ranks))
        if not released:
            break
        ids = [job.id for job, _ in released]
        rep.replicator.forget(ids)
        rep.rereplicator.discard(ids)
        failed = await _send_all(rep, released, deadline, report)
        await _take_back(rep, failed, report)
        if failed or rep.clock.now() >= deadline:
            break
    report.still_running = sum(1 for job in rep.engine.owned() if not is_final(job.state))
    report.still_running -= report.readopted
    report.backups_released = await _release_backups(rep, deadline)
    log.info("handoff finished: %s", report)
    return report


async def _send_all(rep, items: list, deadline: datetime, report: HandoffReport) -> list:
    """Hand off every (job, backups) item. Returns the items nobody took."""
    view = rep.membership.view()
    fallback = [member.member_id for member in rep.replicator.candidates(len(view.members))]
    groups: dict[str, list] = {}
    failed = []
    for item in items:
        ranks = item[1]
        alive = [
            member_id
            for member_id in sorted(ranks, key=lambda member_id: ranks[member_id])
            if view.state_of(member_id) is MemberState.ALIVE
        ]
        if alive:
            target = alive[0]  # the best-ranked backup that is alive
        else:
            target = fallback[0] if fallback else None
        if target is None:
            failed.append(item)
        else:
            groups.setdefault(target, []).append(item)
    results = await asyncio.gather(
        *(
            _send_group(rep, target, group, fallback, deadline, report)
            for target, group in groups.items()
        )
    )
    for rest in results:
        failed.extend(rest)
    return failed


async def _send_group(rep, target: str, items: list, fallback: list[str], deadline, report) -> list:
    """Send items to `target` in batches; if it refuses, try the fallback pods in order."""
    failed = []
    targets = [target] + [member_id for member_id in fallback if member_id != target]
    for batch in batches(items, lambda item: job_bytes(item[0]), rep.settings.handoff_batch):
        while targets:
            if await _send(rep, targets[0], [job for job, _ in batch], deadline):
                report.handed_off += len(batch)
                report.memory_jobs += sum(1 for job, _ in batch if job.durability.replicas == 0)
                break
            targets.pop(0)
        else:
            failed.extend(batch)
    return failed


async def _send(rep, to: str, jobs: list[Job], deadline: datetime) -> bool:
    remaining = deadline - rep.clock.now()
    if remaining <= timedelta():
        return False
    try:
        reply = await rep.transport.request(
            to, Handoff(jobs), min(rep.settings.request_timeout, remaining)
        )
    except TransportError as e:
        log.warning("handoff of %d job(s) to %s failed: %s", len(jobs), to, e)
        return False
    return isinstance(reply, Ack) and reply.ok


async def _take_back(rep, items: list, report: HandoffReport) -> None:
    if not items:
        return
    log.error(
        "%d job(s) could not be handed off; keeping them here (REPLICATED ones will be taken "
        "over through their backup; MEMORY ones are lost if this process exits)",
        len(items),
    )
    rep.metrics.inc(m.HANDOFF_FAILED, len(items))
    for job, ranks in items:
        await rep.engine.adopt(job)
        rep.replicator.unforget(job.id, ranks)
        if len(ranks) < job.durability.replicas:
            rep.rereplicator.mark([job.id])
    report.readopted += len(items)


async def _release_backups(rep, deadline: datetime) -> int:
    owners = {owner: sorted(job_ids) for owner, job_ids in rep.backups.jobs_by_owner().items()}
    await asyncio.gather(*(_release(rep, owner, ids, deadline) for owner, ids in owners.items()))
    released = 0
    for owner in owners:
        released += len(rep.backups.take_owner(owner))
    return released


async def _release(rep, owner: str, job_ids: list, deadline: datetime) -> None:
    size = rep.settings.handoff_batch
    for start in range(0, len(job_ids), size):
        remaining = deadline - rep.clock.now()
        if remaining <= timedelta():
            return
        msg = ReleaseBackup(job_ids[start : start + size])
        try:
            await rep.transport.request(owner, msg, min(rep.settings.request_timeout, remaining))
        except TransportError as e:
            # The owner also re-replicates when it sees us leave.
            log.debug("release_backup to %s failed: %s", owner, e)
            return
