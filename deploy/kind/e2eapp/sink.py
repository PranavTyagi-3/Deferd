"""In-memory run recorder, an ASGI app under uvicorn (one worker: the state is in memory). It runs
on the control-plane node, which the tests never kill, so its record survives every fault.

POST /run     {"job", "pod", "attempt", "phase": "start"|"end"}   one run event
POST /acked   {"tag", "jobs": [{"id", "due"}]}                     jobs schedule() acknowledged
GET  /report?tag=T                                                 outcome of one load run
GET  /runs                                                         {"runs": {job: [pod, ...]}}
POST /reset                                                        forget everything
GET  /healthz

A duplicate is the same attempt of a job started more than once: a retry after a failure is a
new attempt, but an attempt re-run after its owner died keeps its number.
"""

import json
import time
from collections import Counter, defaultdict
from typing import Any
from urllib.parse import parse_qs

_starts: dict[str, list[tuple[str, int, float]]] = defaultdict(list)  # job -> (pod, attempt, t)
_ends: dict[str, list[tuple[str, int, float]]] = defaultdict(list)
_acked: dict[str, tuple[str, float]] = {}  # job -> (tag, due epoch)


def _pct(values: list[float], p: float) -> float | None:
    if not values:
        return None
    values = sorted(values)
    return round(values[min(len(values) - 1, int(p * len(values)))], 3)


def _report(tag: str | None) -> dict[str, Any]:
    jobs = [j for j, (t, _) in _acked.items() if tag is None or t == tag]
    missing = [j for j in jobs if j not in _ends]
    never_started = [j for j in jobs if j not in _starts]
    duplicates: dict[str, list[str]] = {}
    extra = 0
    lateness: list[float] = []
    per_pod: Counter[str] = Counter()
    for j in jobs:
        starts = _starts.get(j, [])
        by_attempt = Counter(a for _, a, _ in starts)
        dup = sum(n - 1 for n in by_attempt.values() if n > 1)
        if dup:
            duplicates[j] = [p for p, _, _ in starts]
            extra += dup
        if starts:
            lateness.append(min(t for _, _, t in starts) - _acked[j][1])
        for p, _, _ in starts:
            per_pod[p] += 1
    attempts = Counter(len({a for _, a, _ in _starts.get(j, [])}) for j in jobs)
    return {
        "acked": len(jobs),
        "finished": len(jobs) - len(missing),
        "missing": len(missing),
        "missing_sample": missing[:20],
        "never_started": len(never_started),
        "duplicated_jobs": len(duplicates),
        "extra_runs": extra,
        "duplicate_sample": dict(list(duplicates.items())[:10]),
        "attempts": dict(attempts),
        "lateness_s": {
            "p50": _pct(lateness, 0.50),
            "p95": _pct(lateness, 0.95),
            "p99": _pct(lateness, 0.99),
            "max": round(max(lateness), 3) if lateness else None,
        },
        "starts_per_pod": dict(per_pod),
    }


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
                await send({"type": "lifespan.shutdown.complete"})
                return
    if scope["type"] != "http":
        return
    path, method = scope["path"], scope["method"]
    now = time.time()
    if path == "/run" and method == "POST":
        doc = json.loads(await _body(receive))
        target = _starts if doc.get("phase", "start") == "start" else _ends
        target[str(doc["job"])].append((str(doc["pod"]), int(doc.get("attempt", 1)), now))
        await _respond(send, 200, {"ok": True})
    elif path == "/acked" and method == "POST":
        doc = json.loads(await _body(receive))
        for job in doc["jobs"]:
            _acked[str(job["id"])] = (str(doc["tag"]), float(job["due"]))
        await _respond(send, 200, {"ok": True})
    elif path == "/report":
        query = parse_qs(scope.get("query_string", b"").decode())
        await _respond(send, 200, _report(query.get("tag", [None])[0]))
    elif path == "/runs":
        await _respond(send, 200, {"runs": {j: [p for p, _, _ in s] for j, s in _starts.items()}})
    elif path == "/reset" and method == "POST":
        _starts.clear()
        _ends.clear()
        _acked.clear()
        await _respond(send, 200, {"ok": True})
    elif path == "/healthz":
        await _respond(send, 200, {"ok": True})
    else:
        await _respond(send, 404, {"error": "not found"})
