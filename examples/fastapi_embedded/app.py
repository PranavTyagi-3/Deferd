"""FastAPI app in embedded mode: one uvicorn worker per pod, with the scheduler in-process."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta

from fastapi import FastAPI

from examples.fastapi_embedded.jobs import scheduler


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    # Joins the cluster before serving. On shutdown, hands off owned jobs and leaves.
    async with scheduler.run():
        yield


app = FastAPI(lifespan=lifespan)


@app.post("/orders/{order_id}/reminder")
async def schedule_reminder(order_id: int) -> dict[str, str]:
    job_id = await scheduler.schedule(
        "send_reminder",
        {"order_id": order_id},
        delay=timedelta(minutes=30),
    )
    return {"job_id": str(job_id)}
