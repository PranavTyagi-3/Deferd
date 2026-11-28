"""App container: the web workers' side of dedicated mode.

Runs under uvicorn with several workers, next to the `deferd run` process in the same pod, and
schedules through the local socket (`DEFERD_SOCKET`), exactly like gunicorn workers would.

POST /schedule  {"jobs": [{"handler", "payload", "delay"?, "at"?, "durability"?}, ...]}
                -> {"results": [{"id": ...} | {"error": "<DeferdError subclass>"}, ...]}
GET  /healthz
"""

import asyncio
import json
import os
from datetime import datetime, timedelta
from typing import Any

from deferd.errors import DeferdError
from deferd.local import LocalClient

_client: LocalClient | None = None


def _local() -> LocalClient:
    global _client
    if _client is None:
        _client = LocalClient(os.environ["DEFERD_SOCKET"], timeout=30.0)
    return _client


async def _one(job: dict[str, Any]) -> dict[str, str]:
    delay = job.get("delay")
    at = job.get("at")
    try:
        job_id = await _local().schedule(
            job["handler"],
            job.get("payload", {}),
            delay=None if delay is None else timedelta(seconds=float(delay)),
            at=None if at is None else datetime.fromisoformat(at),
            durability=job.get("durability"),
        )
    except DeferdError as e:
        return {"error": type(e).__name__}
    return {"id": str(job_id)}


async def _body(receive: Any) -> bytes:
    chunks: list[bytes] = []
    while True:
        message = await receive()
        chunks.append(message.get("body", b""))
        if not message.get("more_body"):
            return b"".join(chunks)


async def _respond(send: Any, status: int, doc: object) -> None:
    data = json.dumps(doc).encode()
    await send(
        {
            "type": "http.response.start",
            "status": status,
            "headers": [
                (b"content-type", b"application/json"),
                (b"content-length", str(len(data)).encode()),
            ],
        }
    )
    await send({"type": "http.response.body", "body": data})


async def app(scope: dict[str, Any], receive: Any, send: Any) -> None:
    if scope["type"] == "lifespan":
        while True:
            message = await receive()
            if message["type"] == "lifespan.startup":
                await send({"type": "lifespan.startup.complete"})
            elif message["type"] == "lifespan.shutdown":
                if _client is not None:
                    await _client.close()
                await send({"type": "lifespan.shutdown.complete"})
                return
    if scope["type"] != "http":
        return
    path, method = scope["path"], scope["method"]
    if path == "/healthz":
        await _respond(send, 200, {"ok": True})
    elif path == "/schedule" and method == "POST":
        jobs = json.loads(await _body(receive))["jobs"]
        results = await asyncio.gather(*(_one(j) for j in jobs))
        await _respond(send, 200, {"results": results})
    else:
        await _respond(send, 404, {"error": "not found"})
