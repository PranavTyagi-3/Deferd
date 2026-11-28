# Changelog

All notable changes are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/).

## [0.0.3] - 2026-11-29

### Added
- Project links, keywords and classifiers on PyPI, and a `py.typed` marker.
- A workflow that publishes to PyPI with Trusted Publishing when a GitHub Release is published.

### Changed
- README links are absolute, so they work on PyPI.

## [0.0.2] - 2026-11-29

### Fixed
- A message could be lost when a peer connection closed while the sender was batching messages;
  it is now sent on the next connection.

## [0.0.1] - 2026-11-29

### Added
- `Durability(min_replicas=...)`: `schedule()` waits for that many backups. With `min_replicas=0`,
  a replicated job is accepted with no backup when no other pod is free, and
  `deferd_accepted_without_backup_total` counts those jobs.
- Up to three backups per job with `Durability(replicas=...)`, placed on different nodes where
  possible.
- Ranked takeover: the first backup takes over at once, and each later one waits
  `takeover_stagger` (10 s) more. If two backups take over at the same version, the lower member
  id keeps the job.
- Settings `takeover_stagger` and `max_backup_copies` (400,000 copies a pod holds for others).
- Simulation chaos tests for jobs with several backups.
- Persistence. `Scheduler(store=...)` (or `DEFERD_STORE`) takes a MySQL (`mysql://`), MongoDB
  (`mongodb://`), Redis (`redis://`) or in-memory (`memory://`) store. The URL can carry
  `?app_name=` (defaults to the scheduler's `app_name`), and MySQL also takes `?table=`.
- Elasticsearch store (`elasticsearch://`, extra `deferd[elasticsearch]`), with conditional writes on
  `if_seq_no` and `if_primary_term`.
- `PERSISTED` and `DURABLE` policies. The store insert is the commit point, and for `DURABLE` the
  backup follows it. Every state change of a persisted job is a conditional write on its version
  and owner, so the store settles any ownership race.
- Recovery of persisted jobs: a pod claims the jobs of owners that are gone when it starts, then
  every 10 seconds. A takeover claims a persisted job in the store before it adopts it.
- While the store is unreachable, `schedule()` of a persisted job raises `DurabilityNotSatisfied`,
  running jobs continue, and `/readyz` reports "ready (store unreachable)".
- Cleanup of finished jobs, kept for the handler's `retain_for`, else `finished_retention` (default
  7 days, at least 10 minutes).
- A pod starts while the store is unreachable. Persisted jobs are refused until the store connects,
  and the pod recovers its jobs then.
- One application per `app_name` in a store. With Kubernetes discovery, a second application under
  the same name is refused at startup. Settings `app_name_takeover` and `app_stale_after` control
  replacement.
- `deferd migrate --store URL` creates the MySQL schema (numbered migrations) and MongoDB indexes.
  `deferd check --store URL` prints the store's health, safety and notes.
- Metrics `deferd_store_pending_writes`, `deferd_store_up` and `deferd_store_claimed_total`.
- Settings `store`, `finished_retention`, `recovery_interval`, `cleanup_interval`,
  `store_claim_batch` and `allow_unsafe_store`. A store that is UNSAFE, such as Redis without AOF,
  is refused at startup unless `allow_unsafe_store` is set.

- A pod without permission to read pods stops at startup with a message that names the service
  account and the RBAC to add (`deploy/kubernetes/rbac.yaml`), instead of the bare API error.

### Changed
- `namespace` is renamed to `app_name`: `Scheduler(app_name=...)`, env `DEFERD_APP_NAME`, and the store
  URL option `?app_name=`. It names the application, not the Kubernetes namespace.
- Rewrote the package for readability: `jobs/`, `engine/`, `cluster/` (membership, discovery,
  network), `replication/`, plus `node.py`, `scheduler.py`, `local.py` and `admin.py`. The
  public API (`deferd.Scheduler`, `Durability`, errors, `deferd.testing`) is unchanged.
- The web-worker client moved to `deferd.local` (`LocalClient`, `SyncLocalClient`).
- Metrics are always served as Prometheus text from an in-memory registry; the `prometheus`
  extra is gone.
- Failure detection is part of membership; Kubernetes node readiness comes from discovery
  instead of a second pod watch.
