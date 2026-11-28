# Docker Compose: three nodes, static discovery

Three deferd nodes on one Docker network, for local development and for trying out failover. The
peers are fixed in `DEFERD_PEERS`, so this uses static discovery instead of Kubernetes.

Each node runs the FastAPI embedded example (`examples/fastapi_embedded`).

## Run

```bash
cd deploy/compose
docker compose up --build
```

Optionally set a secret (the default is for local use only):

```bash
DEFERD_SECRET="$(openssl rand -hex 32)" docker compose up --build
```

| Node | App | Admin (`/readyz`, `/metrics`) |
|---|---|---|
| `node-a` | http://localhost:8001 | http://localhost:9091 |
| `node-b` | http://localhost:8002 | http://localhost:9092 |
| `node-c` | http://localhost:8003 | http://localhost:9093 |

The cluster port 7946 stays inside the Compose network. It is not published to the host.

## Try it

```bash
# Schedule a reminder on node-a. The job's owner is node-a, and a backup goes to node-b or node-c.
curl -X POST http://localhost:8001/orders/123/reminder

# Check that the nodes have joined.
curl -s http://localhost:9091/readyz
```

Failover:

```bash
docker compose stop node-a     # SIGTERM: graceful, hands its jobs off first
docker compose kill node-b     # SIGKILL: a crash, the backup takes over after failure detection
```

Scheduled jobs owned by the stopped node should still fire on the surviving nodes. Check where a
job is with `curl -s http://localhost:9092/debug/jobs/<job id>` (owner or backup), or the cluster
with `/debug/members`.

## Notes

- Every node must have the same `DEFERD_PEERS` list. Nothing checks this, so copy it exactly.
- The Compose setup does not use persistence. Stopping all three nodes at once loses every job,
  which is the limit of jobs without a store described in the main README.
- The image is built from the repository root with `Dockerfile` in this directory.
