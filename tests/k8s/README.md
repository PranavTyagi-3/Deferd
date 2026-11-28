# Kubernetes end-to-end tests

These run deferd on a real kind cluster (1 control plane, 3 workers) and try to break it: rolling
deploys, scaling, pods and processes killed, and whole nodes powered off or cut off the network.
Every scenario runs under load and ends by checking, at a sink, that every acknowledged job ran.

| Test | Checks |
|---|---|
| `test_new_pods_become_ready` | Rollout completes, `/healthz` and `/readyz` are 200, every member sees all members. |
| `test_pods_spread_over_nodes` | Pods land on several nodes, and deferd's node names match Kubernetes. |
| `test_backups_land_on_a_different_node_from_their_owner` | For 30 jobs, no backup shares its owner's node (`/debug/jobs/<id>`). |
| `test_rolling_deploy_under_load_loses_nothing` | `kubectl rollout restart` under steady load: every job runs exactly once. |
| `test_deleting_random_pods_under_load_loses_no_replicated_job` | Hard and graceful pod deletes under load: no job lost; duplicates are counted and printed. |
| `test_scale_up_under_load` | 3 → 6 pods: all six join, new pods take backups, every job runs exactly once. |
| `test_scale_down_under_load` | 6 → 2 pods at once (four simultaneous handoffs): every job runs exactly once. |
| `test_scale_down_to_one_and_back` | 3 → 1: REPLICATED is refused (never downgraded), MEMORY accepted, earlier jobs survive on the last pod; 1 → 3: they get backups again. |
| `test_process_crash_is_a_restart_with_new_incarnation` | SIGKILL of the deferd process (like an OOM kill): same pod, new incarnation, its jobs taken over, each runs exactly once. |
| `test_node_dies_unexpectedly` | `docker kill` of a worker node under load: no REPLICATED job lost; MEMORY jobs on that node are lost, as documented; Kubernetes reschedules the pods. |
| `test_node_partitioned_then_heals` | A worker cut off the network for 30 s, then reconnected: no job lost (duplicates allowed during a partition). |

## Run locally

Needs Docker running, `kind` and `kubectl` on `PATH`, and `uv`. Works on Linux, macOS and Windows
(Docker Desktop; run from Git Bash or PowerShell).

```bash
uv sync --all-extras
DEFERD_E2E=1 uv run pytest tests/k8s -v -s
```

Without `DEFERD_E2E=1`, or without the tools, the whole directory is skipped with a reason.
In CI (`CI` set) a missing tool fails instead of skipping.

The session fixture builds `deploy/kind/Dockerfile` as `deferd-e2e:dev`, creates the kind cluster
`deferd-e2e` from `deploy/kind/kind-config.yaml`, loads the image, applies `deploy/kind` (a
kustomize overlay on `deploy/kubernetes`), and waits for rollout and `/readyz`. It deletes the
cluster at the end. A full run takes roughly 30–45 minutes.

| Variable | Effect |
|---|---|
| `DEFERD_E2E=1` | Enable the suite. |
| `DEFERD_E2E_KEEP=1` | Keep the cluster afterwards (context `kind-deferd-e2e`, namespace `deferd-e2e`). |
| `DEFERD_E2E_REUSE=1` | Reuse an existing cluster: rebuild and reload the image, re-apply, restart the pods. Much faster when iterating. |
| `DEFERD_E2E_LOGS=<dir>` | Where every app pod's log is streamed, from the moment the pod appears, so logs of deleted pods survive. Default `build/e2e-logs`. |
| `DEFERD_E2E_ARTIFACTS=<dir>` | Where descriptions, events and sink records go. Written on failure, or always when set. Default `build/e2e-artifacts`. |
| `DEFERD_E2E_KILLS=<n>` | Pod deletions in the random-delete test (default 4). |
| `DEFERD_E2E_SEED=<n>` | Seed for choosing victims (pods and nodes; default 1). |

Everything the tests do goes through `docker`, `kind`, `kubectl` and HTTP calls made with
`kubectl exec`. The suite never imports deferd.

## How faults are injected

- **Pods:** `kubectl delete pod` (graceful, or `--grace-period=0 --force`), and `kubectl scale`.
- **Processes:** `pkill -9` of `deferd run` from inside the node container: the container restarts
  in the same pod with a new incarnation.
- **Nodes:** each kind node is a Docker container. `docker kill <node>` is a power-off;
  `docker network disconnect kind <node>` is a partition. The e2e overlay sets a 15 s toleration
  for `unreachable`/`not-ready`, so Kubernetes evicts the pods of a dead node within the test
  instead of after the default 5 minutes. Pods left `Terminating` on a dead node are force-deleted,
  as the pod garbage collector eventually would. After each scenario every node is started and
  reconnected again and the deployment is scaled back to 3.
- **Overlay extras:** the sink runs on the control-plane node, which the tests never kill, and the
  optional node-reading permission is granted, so zone lookup and node-not-ready signals run.

## How runs are counted

Each handler run is POSTed to a sink pod (`deferd-e2e-sink`). Counting log lines would lose the
runs of any pod we delete, because its logs go with it. Jobs are scheduled with
`kubectl exec <pod> -- python -m e2eapp.schedule`, which prints a job id only after `schedule()`
returned. So "scheduled" means "acknowledged", and the tests assert each such id reached the sink
at least once, and exactly once where no failure makes a duplicate unavoidable.

## CI

`.github/workflows/e2e.yml` runs this on `workflow_dispatch` and on pushes to `main`. On failure it
uploads `build/e2e-artifacts` (pod logs, `kubectl describe`, events, `kind export logs`).
