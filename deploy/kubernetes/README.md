# Kubernetes deployment

Plain manifests with a `kustomization.yaml`, for an app labelled `app: orders`. Replace `orders`,
the image, and the app module (`orders.main:app`) with your own.

## Files

| File | What it does |
|---|---|
| `deployment.yaml` | The app: 3 replicas, `RollingUpdate`, downward API env vars, the shared secret, named ports (`http` 8000, `deferd` 7946, `admin` 9090), readiness on `/readyz`, liveness on `/healthz`, a `preStop` sleep, a 60 s termination grace period, soft spreading across nodes. |
| `rbac.yaml` | ServiceAccount, plus a Role and RoleBinding that let deferd list and watch pods. The cluster-wide node rights for zone awareness are included but commented out. |
| `pdb.yaml` | PodDisruptionBudget with `maxUnavailable: 1`, so drains and upgrades take pods down one at a time. |
| `networkpolicy.yaml` | Allows cluster port 7946 only between pods labelled `app: orders`. App and admin ports get explicit rules so they keep working. |
| `service.yaml` | ClusterIP for app traffic on port 8000. The cluster port is never exposed through a Service. |
| `secret.example.yaml` | Placeholder for the shared secret. Not part of the kustomization. |
| `kustomization.yaml` | Lists everything above except the secret example. |

## Deploy

```bash
# 1. Create the secret (do not commit the value).
kubectl create secret generic deferd-secret \
  --from-literal=DEFERD_SECRET="$(openssl rand -hex 32)" -n orders

# 2. Apply the manifests.
kubectl apply -k deploy/kubernetes -n orders

# 3. Check placement and readiness.
kubectl get pods -n orders -o wide
curl -s http://<pod-ip>:9090/readyz      # on a pod, or via kubectl port-forward
```

`secret.example.yaml` documents the secret's shape. Do not apply it as-is.

## Rules for jobs without a store

`MEMORY` and `REPLICATED` jobs live in pod memory, and replicated jobs are copied to backup pods.
Two failures lose them: an owner and its backups dying together, or every pod restarting at once.
These rules make both unlikely. `PERSISTED` and `DURABLE` jobs also survive both.

1. **Never use `Recreate`.** It stops every pod before starting new ones, so every copy of every
   job is lost at once. The Deployment uses `RollingUpdate` with `maxUnavailable: 0`.
2. **Never scale to zero while jobs are pending.** Scaling to zero is a whole-cluster restart.
3. **Run at least two replicas, on different nodes.** The Deployment asks for spreading with *soft*
   rules (`preferredDuringScheduling…` anti-affinity and a `ScheduleAnyway` topology spread). Soft
   rules keep pods from going `Pending` when there are more pods than nodes. Check the spread with
   `kubectl get pods -o wide`. deferd reports jobs placed on the same node as weakly placed, so
   watch that in metrics too.
4. **Keep the PodDisruptionBudget.** It stops a drain from taking out two copies at once.
5. **Keep `terminationGracePeriodSeconds` above** the preStop sleep, plus the handoff time, plus the
   longest job you are willing to wait for. The default of 60 s suits short handlers. Raise it for
   longer ones.

Rolling the shared secret (`DEFERD_SECRET`) is a planned event. During the rollout, old and new
pods hold different secrets and cannot complete the handshake. Plan a window for it.

## If a pod doesn't start

- **`deferd can't read pods in namespace ...: the Kubernetes API refused it (403)`**: the pod runs
  without a service account that may read pods. Apply `rbac.yaml` and set `serviceAccountName` in
  the Deployment. The message names the account the pod used (usually `default`).
- **`not allowed to list or watch pods (403)`** in the logs of a running pod: the Role lost `list`
  or `watch`. Pods already in the cluster keep working; new pods are not found until it is fixed.
- **`not allowed to read nodes (403)`** (INFO, once): optional. Zones and node-readiness checks are
  off until you grant `get` on nodes (the commented-out ClusterRole in `rbac.yaml`). Pods retry
  every 10 minutes, so no restart is needed after granting it.
- **`pod ... has no container port named 'deferd'`**: add the `deferd` port (7946) to the container.

## Dedicated-process variant

Use this when the app runs several worker processes per pod (gunicorn with `-w 4`). Embedded mode
gives each pod one scheduler, and this variant keeps it that way: the workers are clients of a
separate `deferd run` process that is the only cluster member in the pod.

Put the scheduler in its own container, in the same pod, sharing an `emptyDir` for the socket.
Each container then restarts and gets its own resource limits.

```yaml
spec:
  volumes:
    - name: deferd-socket
      emptyDir: {}
  containers:
    - name: web
      image: registry.example.com/orders:1.0.0
      command: ["gunicorn", "orders.main:app", "-k", "uvicorn.workers.UvicornWorker",
                "-w", "4", "-b", "0.0.0.0:8000"]
      ports:
        - name: http
          containerPort: 8000
      volumeMounts:
        - name: deferd-socket
          mountPath: /run/deferd
    - name: deferd
      image: registry.example.com/orders:1.0.0
      command: ["deferd", "run", "orders.jobs:scheduler"]
      ports:
        - name: deferd
          containerPort: 7946
        - name: admin
          containerPort: 9090
      env:
        # same env block as deployment.yaml: DEFERD_DISCOVERY, DEFERD_SECRET, downward API
      readinessProbe:
        httpGet: { path: /readyz, port: admin }
      livenessProbe:
        httpGet: { path: /healthz, port: admin }
      volumeMounts:
        - name: deferd-socket
          mountPath: /run/deferd
```

The web container's `scheduler.client()` must find the socket in the shared mount. The socket path
comes from the runtime configuration. Point both containers at the same location.
The probes belong to the `deferd` container. Everything else in `deployment.yaml` (strategy,
spreading, PDB, RBAC, NetworkPolicy) applies unchanged to the pod.
