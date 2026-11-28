# Queue consumer

A consumer reads messages from a queue and schedules follow-up jobs. For example, a
`payment.failed` message schedules a payment reminder 30 minutes later.

`consumer.py` uses **embedded mode**: it runs `async with scheduler.run()` and is a cluster member
itself. It can't reach another pod's scheduler, so it must join the cluster to schedule into it.

The queue is an in-memory stub (`StubQueue`). Swap in your broker's client.

## Run locally

From the repository root:

```bash
export DEFERD_DISCOVERY=static DEFERD_SELF_ID=consumer-1 DEFERD_PEERS=consumer-1=127.0.0.1:7946
export DEFERD_SECRET=dev-only-change-me

python -m examples.consumer.consumer
```

With one peer, `schedule()` raises, because the default `REPLICATED` durability needs a backup. Run
it next to other members (see `deploy/compose`) to see jobs scheduled and fired.

## Run in Kubernetes

Run it as its own Deployment, with the same `app_name` and the same rules as the app: at least two
replicas on different nodes, `RollingUpdate`, a PodDisruptionBudget, and enough termination grace.
Use `deploy/kubernetes` as the template, with `DEFERD_POD_*` and the RBAC. The `app: orders` label
puts the consumer pods in the same cluster as the app.

## How the loop works

1. Receive a message.
2. Call `schedule()`. It returns after the job's commit point (the backup has acknowledged, for
   `REPLICATED`).
3. Ack the message.

Ack comes last. If the process dies between steps 2 and 3, the broker redelivers the message.

## Duplicates

Two kinds of duplicate are possible. Know which one you're handling.

- **Duplicate execution** (same job, run twice): the handler's `ctx.job_id` is the idempotency
  key. The example does this.
- **Duplicate scheduling** (the same message schedules two jobs): a redelivered message gets a new
  `job_id`, so `ctx.job_id` doesn't catch it. Key the side effect on a stable business ID instead,
  such as `message_id` in the payload. Deduplication by key at schedule time isn't available in
  v1. It's planned for v2.

## Handler placement

The follow-up handler is defined in `consumer.py`, so this process must be able to run it. If you
move it, keep the handler definition in sync wherever it runs.
