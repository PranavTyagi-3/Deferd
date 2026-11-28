"""Web app for the dedicated-process example. Runs under gunicorn; deferd runs separately."""

from datetime import timedelta

from fastapi import FastAPI

from examples.fastapi_gunicorn.jobs import scheduler

app = FastAPI()

# Each gunicorn worker gets its own client. All of them talk to the local deferd process over a
# Unix socket. Only that process joins the cluster, so the web workers never do.
client = scheduler.client()


@app.post("/orders/{order_id}/reminder")
async def schedule_reminder(order_id: int) -> dict[str, str]:
    job_id = await client.schedule(
        "send_reminder",
        {"order_id": order_id},
        delay=timedelta(minutes=30),
    )
    return {"job_id": str(job_id)}
