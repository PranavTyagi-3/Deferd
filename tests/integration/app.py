"""The app the integration tests run with ``python -m deferd run tests.integration.app:scheduler``.

Everything else (peers, ports, secret, timings) comes from DEFERD_* variables. The handler
appends this member's id to ``$DEFERD_IT_OUT/<job id>.runs``, one line per run.
"""

import os
from pathlib import Path
from typing import Any

from deferd import JobContext, Scheduler

scheduler = Scheduler(app_name="it")


@scheduler.handler()
async def record(payload: dict[str, Any], ctx: JobContext) -> None:
    out = Path(os.environ["DEFERD_IT_OUT"]) / f"{ctx.job_id}.runs"
    with out.open("a", encoding="utf-8") as f:
        f.write(os.environ.get("DEFERD_SELF_ID", "?") + "\n")
