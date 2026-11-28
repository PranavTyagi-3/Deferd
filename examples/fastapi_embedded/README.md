# FastAPI, embedded mode

The scheduler runs inside the app process. Use this when each pod runs a single worker process,
such as `uvicorn` with one worker. For `gunicorn` with several workers, see
[`fastapi_gunicorn`](../fastapi_gunicorn/README.md).

Files:

- `jobs.py`: the `Scheduler` and the `send_reminder` handler.
- `app.py`: a FastAPI app whose lifespan runs `async with scheduler.run()`, and an endpoint that
  schedules a reminder 30 minutes out.

## Run locally

From the repository root, with static discovery and three peers (or just one, for a single node):

```bash
export DEFERD_DISCOVERY=static
export DEFERD_SELF_ID=node-a
export DEFERD_PEERS=node-a=127.0.0.1:7946
export DEFERD_SECRET=dev-only-change-me

uvicorn examples.fastapi_embedded.app:app --port 8000

curl -X POST http://localhost:8000/orders/123/reminder
```

With one peer, the backup has nowhere to go. `schedule()` raises in that case, because
`REPLICATED` is the default and no backup is available. Use `deploy/compose` to run three nodes.

## Run in Kubernetes

Use `deploy/kubernetes`. Its Deployment runs this pattern with `uvicorn --workers` left at one.
Replace `orders.main:app` with your app's module.

## Points to note

- **Handlers must be idempotent.** `ctx.job_id` is the same on every retry and after a takeover,
  so pass it to the downstream system as the idempotency key. The example's handler does this.
- **Shutdown.** Leaving the `async with scheduler.run()` block hands off owned jobs to their
  backups. The Kubernetes `terminationGracePeriodSeconds` must allow for this.
- **Don't add workers.** Several uvicorn workers in one pod would each try to be a cluster member.
  Use the dedicated-process pattern instead.
