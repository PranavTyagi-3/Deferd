# Benchmarks

```bash
uv run python -m benchmarks                      # everything, full sizes (several minutes)
uv run python -m benchmarks --quick              # small sizes, about a minute
uv run python -m benchmarks throughput failover  # selected benchmarks
```

Results are printed and written to `benchmarks/results.json` (with Python version and platform).
Numbers depend heavily on the machine; compare runs on the same machine only. Everything runs on
localhost, so network cost is loopback cost, not a real pod-to-pod network.

All timing uses `time.perf_counter()` (latencies) or the deferd `RealClock` (due times and
lateness). The repo bans `time.time`, `datetime.now` and `asyncio.sleep` outside the clock.

## What each benchmark measures

| Name | File | What |
|---|---|---|
| `throughput` | `bench_throughput.py` | `schedule()` jobs/s and p50/p99/max latency, per policy |
| `memory` | `bench_memory.py` | Bytes per pending job (owner copy and backup copy) |
| `lateness` | `bench_lateness.py` | How late a burst of simultaneously due jobs starts |
| `failover` | `bench_failover.py` | How late a job runs when its owner dies |

### throughput

- **MEMORY**: an embedded `Scheduler` with a real clock and no peers; 64 concurrent `schedule()`
  calls in one event loop.
- **REPLICATED**: three real `python -m deferd run benchmarks.app:scheduler` processes (static
  discovery, shared secret, loopback-TCP client endpoints, as in
  `tests/integration/test_localhost_cluster.py`). The benchmark process opens one `LocalClient`
  per member and spreads 64 concurrent requests round-robin over them. Each call returns after the
  job is on its owner and acknowledged by a backup.
- Jobs are due in one hour, so nothing runs during the measurement. Latency is per call, measured
  at the caller. A short warm-up is excluded.

### memory

- **Single node**: N MEMORY jobs on an embedded node, `tracemalloc` before and after (with
  `gc.collect()`), divided by N. Includes the job object, payload, timer entry and engine
  bookkeeping. Measured with a minimal payload and with 256 extra bytes of payload.
- **Backup copy**: two members built with `build_node` on a `FakeClock` and `SimNetwork`. The
  growth of N REPLICATED jobs is owner + backup (both members live in this process). The same
  cluster holding N MEMORY jobs gives the owner-only cost. The difference is the backup copy plus
  the owner's replication index.
- `tracemalloc` counts Python allocations only. Process RSS is higher (allocator overhead,
  fragmentation, interpreter baseline). Tracing slows the simulation, so N is smaller there.

### lateness

- K jobs due at the same instant (`at=`) on a real-clock MEMORY node with `max_concurrency` C.
  The handler records its start time; lateness is start minus due time. `work_ms` is a handler that
  awaits that long (simulating I/O).
- With a burst, lateness is mostly queueing: the last job waits for K / throughput. Throughput is K
  divided by the time from the due time to the last handler finishing.
- The wall clock on Windows ticks about every 15.6 ms (Python 3.12), so lateness values are
  quantized to that step, and sub-15 ms values are not meaningful.

### failover

- A real 3-process cluster with short timings (heartbeat 0.2 s, suspect 0.6 s, dead 2 s, takeover
  delay 1 s, the integration-test settings). A REPLICATED job is scheduled on `a` with an absolute
  due time 3 s ahead. `a` is hard-killed 0.3 s before the due time, so the job can only run after
  the backup notices the death and takes over.
- The handler records its start time. Failover time is that minus the due time; kill-to-run is
  also reported. Each trial uses a fresh cluster. A control trial with no kill shows normal
  lateness for the same path.
- Compare with `dead_after_s` and `takeover_delay_s` in the output. Production defaults are longer
  (see `Settings`), so absolute numbers here do not transfer.

## Caveats

- One machine, loopback only, one run per case; the load generator shares the CPU with the
  cluster processes it measures.
- Cluster startup and shutdown are excluded from the measurements.
- `results.json` is overwritten on each run (a partial run records only what ran).
