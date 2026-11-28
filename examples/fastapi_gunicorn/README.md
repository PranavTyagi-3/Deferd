# FastAPI with gunicorn: dedicated-process mode

Use this when the app runs several worker processes per pod. Each web worker is a *client*. One
`deferd run` process per pod is the cluster member, and the workers reach it over a Unix socket.
Workers never join the cluster, so copies of a job can't land in the same pod by accident.

Files:

- `jobs.py`: the `Scheduler` and the `send_reminder` handler. `deferd run` imports this module.
- `app.py`: a FastAPI app that uses `scheduler.client()` to schedule a reminder.

## Run locally

From the repository root, in two terminals. Same environment in both, including the same
`DEFERD_*` variables:

```bash
# Terminal 1: the scheduler process (the cluster member)
export DEFERD_DISCOVERY=static DEFERD_SELF_ID=node-a DEFERD_PEERS=node-a=127.0.0.1:7946
export DEFERD_SECRET=dev-only-change-me
deferd run examples.fastapi_gunicorn.jobs:scheduler

# Terminal 2: the web workers
gunicorn examples.fastapi_gunicorn.app:app -k uvicorn.workers.UvicornWorker -w 4 -b 0.0.0.0:8000

curl -X POST http://localhost:8000/orders/123/reminder
```

Both processes must see the same socket location. The runtime configuration sets it, so leave it
at the default for a local run.

## Run in Kubernetes

Use the two-container pod in `deploy/kubernetes/README.md` (dedicated-process variant). The web
container runs gunicorn. The `deferd` container runs `deferd run orders.jobs:scheduler`, with
`jobs.py` placed at `orders/jobs.py` in your image.
Both mount the same `emptyDir` for the socket.

## Points to note

- **If the scheduler process is down**, `client.schedule()` raises immediately. It never queues in
  the worker's memory. Decide what your endpoint returns for that (for example, a 503). This
  example lets the exception propagate.
- **Handlers must be idempotent.** Use `ctx.job_id` as the idempotency key, as the example does.
- **Keep `-w` in gunicorn at whatever the app needs.** The number of workers doesn't change the
  cluster view, because only the scheduler process is a member.
