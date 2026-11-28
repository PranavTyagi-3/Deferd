"""Scheduler and handlers for the dedicated-process example.

Run the scheduler process with:  deferd run examples.fastapi_gunicorn.jobs:scheduler
The web workers reach it through scheduler.client() (see app.py).
"""

import logging
import os
from datetime import timedelta
from typing import Any

from deferd import Scheduler

logger = logging.getLogger(__name__)

scheduler = Scheduler(
    app_name="orders",
    # The deployment sets DEFERD_DISCOVERY (kubernetes in a cluster, static locally).
    discovery=os.environ.get("DEFERD_DISCOVERY", "static"),
)


async def send_reminder_email(order_id: int, idempotency_key: str) -> None:
    """Stand-in for your mail provider. Most providers accept an idempotency key like this."""
    logger.info("reminder for order %s (key %s)", order_id, idempotency_key)


@scheduler.handler(timeout=timedelta(minutes=5), max_attempts=5)
async def send_reminder(payload: dict[str, Any], ctx) -> None:
    # ctx.job_id is stable across retries and takeovers, so it makes a duplicate run a no-op.
    await send_reminder_email(payload["order_id"], idempotency_key=str(ctx.job_id))
