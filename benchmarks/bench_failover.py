"""Benchmark 4: failover time on a real 3-process localhost cluster.

A REPLICATED job is scheduled on member ``a`` with an absolute due time ``lead`` seconds ahead.
``a`` is then hard-killed (TerminateProcess) shortly before that due time, so the job can only run
after the backup has noticed the death and taken over. The job's handler records the UTC time it
started (``benchmarks.app.record``), so failover time is (run time on the backup) minus (due time),
both read from the system clock of this one machine. Kill-to-run is also reported.

Timings are the integration-test ones: heartbeat 0.2 s, suspect 0.6 s, dead 2 s, takeover delay 1 s.
A control trial with no kill shows the normal lateness of the same path.
"""

import asyncio
from datetime import datetime, timedelta

from benchmarks._common import CLOCK, LocalCluster, Result, percentile, sleep
from deferd.local import LocalClient

DEAD_AFTER = 2.0
TAKEOVER_DELAY = 1.0
KILL_BEFORE_DUE = 0.3  # seconds before the due time at which a is killed


async def one_trial(cluster: LocalCluster, kill: bool) -> tuple[float, float | None, str]:
    """Returns (lateness s, kill-to-run s or None, member that ran the job)."""
    due = CLOCK.now() + timedelta(seconds=3)
    async with LocalClient(cluster.members["a"].endpoint, timeout=5) as client:
        job_id = str(await client.schedule("record", {}, at=due))
    killed_at: datetime | None = None
    if kill:
        await CLOCK.sleep_until(due - timedelta(seconds=KILL_BEFORE_DUE))
        killed_at = CLOCK.now()
        cluster.members["a"].process.kill()
    deadline = CLOCK.monotonic() + 30
    while True:
        runs = cluster.runs().get(job_id, [])
        if runs:
            break
        if CLOCK.monotonic() > deadline:
            raise RuntimeError(f"job did not run within 30 s\n{cluster.logs()}")
        await CLOCK.sleep_until(CLOCK.now() + timedelta(milliseconds=20))
    member, stamp = runs[0]
    ran_at = datetime.fromisoformat(stamp)
    lateness = (ran_at - due).total_seconds()
    kill_to_run = (ran_at - killed_at).total_seconds() if killed_at else None
    return lateness, kill_to_run, member


def trial(kill: bool) -> tuple[float, float | None, str]:
    with LocalCluster() as cluster:
        cluster.wait_ready()
        sleep(0.5)
        return asyncio.run(one_trial(cluster, kill))


def run(quick: bool) -> list[Result]:
    trials = 3 if quick else 10
    control = [trial(kill=False) for _ in range(1 if quick else 3)]
    killed = [trial(kill=True) for _ in range(trials)]
    late = [t[0] for t in killed]
    k2r = [t[1] for t in killed if t[1] is not None]
    return [
        Result(
            "failover",
            "no kill (control)",
            {
                "trials": len(control),
                "lateness_p50_s": round(percentile([t[0] for t in control], 50), 3),
                "lateness_max_s": round(max(t[0] for t in control), 3),
            },
        ),
        Result(
            "failover",
            f"kill owner {KILL_BEFORE_DUE}s before due",
            {
                "trials": trials,
                "dead_after_s": DEAD_AFTER,
                "takeover_delay_s": TAKEOVER_DELAY,
                "lateness_min_s": round(min(late), 3),
                "lateness_p50_s": round(percentile(late, 50), 3),
                "lateness_max_s": round(max(late), 3),
                "kill_to_run_p50_s": round(percentile(k2r, 50), 3),
                "kill_to_run_max_s": round(max(k2r), 3),
                "ran_on": ",".join(sorted({t[2] for t in killed})),
            },
        ),
    ]
