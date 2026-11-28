"""Queue consumer that schedules follow-up jobs, in embedded mode.

The queue is a stub. Replace StubQueue with your broker client (SQS, RabbitMQ, Kafka, ...).
The loop only acks a message after schedule() returns, so a crash before the ack means the
broker redelivers the message. See README.md for what that means for duplicates.
"""

import asyncio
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


class StubQueue:
    """In-memory stand-in for a broker consumer."""

    def __init__(self) -> None:
        self._messages: asyncio.Queue[dict[str, Any]] = asyncio.Queue()

    async def publish(self, message: dict[str, Any]) -> None:
        await self._messages.put(message)

    async def receive(self) -> dict[str, Any]:
        return await self._messages.get()

    async def ack(self, message: dict[str, Any]) -> None:
        logger.info("acked message %s", message["id"])


@scheduler.handler(timeout=timedelta(minutes=2), max_attempts=5)
async def send_followup(payload: dict[str, Any], ctx) -> None:
    # ctx.job_id is stable across retries and takeovers, so use it as the idempotency key.
    logger.info("follow-up for order %s (key %s)", payload["order_id"], ctx.job_id)


async def consume(queue: StubQueue) -> None:
    while True:
        message = await queue.receive()
        try:
            job_id = await scheduler.schedule(
                "send_followup",
                {"message_id": message["id"], "order_id": message["order_id"]},
                delay=timedelta(minutes=message.get("delay_minutes", 30)),
            )
        except Exception:
            # Not acked, so the broker redelivers it. A real broker needs a backoff and a
            # dead-letter queue for messages that keep failing.
            logger.exception("could not schedule follow-up for message %s", message["id"])
            continue
        logger.info("scheduled job %s for message %s", job_id, message["id"])
        await queue.ack(message)


async def main() -> None:
    queue = StubQueue()
    for order_id in range(3):
        await queue.publish({"id": f"msg-{order_id}", "order_id": order_id, "delay_minutes": 5})

    async with scheduler.run():
        await consume(queue)


if __name__ == "__main__":
    asyncio.run(main())
