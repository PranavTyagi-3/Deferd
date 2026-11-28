"""kubectl, docker and kind wrappers for the Kubernetes e2e suite.

The suite deliberately has no dependency on deferd's runtime code. It drives the cluster with
processes and HTTP only.

Time: `time.monotonic` and `asyncio.sleep` are banned in this repo, so waits are bounded loops of
`pause()` calls. Every external call also carries its own subprocess timeout, so a wait can overrun
its nominal limit by at most one call. That is fine for a test of this size.
"""

import json
import os
import subprocess
import threading
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parents[2]
CLUSTER = "deferd-e2e"
CONTEXT = f"kind-{CLUSTER}"
NAMESPACE = "deferd-e2e"
IMAGE = "deferd-e2e:dev"
APP = "deferd-e2e"
APP_SELECTOR = f"app={APP}"
SINK_DEPLOYMENT = "deferd-e2e-sink"
REPLICAS = 3
ADMIN_PORT = 9090

_PAUSE = threading.Event()  # never set: wait() is a plain, interruptible-free sleep


def pause(seconds: float) -> None:
    _PAUSE.wait(seconds)


def wait_until(
    predicate: Callable[[], bool], *, timeout: float, what: str, interval: float = 2.0
) -> None:
    """Poll `predicate` every `interval` seconds, for about `timeout` seconds."""
    attempts = int(timeout / interval) + 1
    for attempt in range(attempts):
        try:
            if predicate():
                return
        except (subprocess.SubprocessError, OSError, ValueError, KeyError):
            pass  # a pod mid-restart answers badly; that is what we are waiting out
        if attempt < attempts - 1:
            pause(interval)
    raise AssertionError(f"timed out after ~{timeout:.0f}s waiting for: {what}")


def run(
    cmd: list[str], *, timeout: float, check: bool = True, cwd: Path | None = None
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
        check=check,
        cwd=cwd or REPO,
    )


def kubectl(
    *args: str, timeout: float = 60, check: bool = True
) -> subprocess.CompletedProcess[str]:
    return run(
        ["kubectl", "--context", CONTEXT, "-n", NAMESPACE, *args], timeout=timeout, check=check
    )


# ------------------------------------------------------------------ cluster lifecycle


def missing_tools() -> list[str]:
    import shutil

    return [tool for tool in ("docker", "kind", "kubectl") if shutil.which(tool) is None]


def docker_running() -> bool:
    try:
        return run(["docker", "info"], timeout=30, check=False).returncode == 0
    except (subprocess.SubprocessError, OSError):
        return False


def cluster_exists() -> bool:
    try:
        out = run(["kind", "get", "clusters"], timeout=60, check=False).stdout
    except (subprocess.SubprocessError, OSError):
        return False
    return CLUSTER in out.split()


def bring_up() -> None:
    if env_flag("DEFERD_E2E_REUSE") and cluster_exists():
        # Iterating locally: keep the cluster, reload a freshly built image, re-apply, restart.
        run(["docker", "build", "-f", "deploy/kind/Dockerfile", "-t", IMAGE, "."], timeout=900)
        run(["kind", "load", "docker-image", IMAGE, "--name", CLUSTER], timeout=600)
        run(["kubectl", "--context", CONTEXT, "apply", "-k", "deploy/kind"], timeout=120)
        kubectl("rollout", "status", "deployment/deferd-e2e-redis", "--timeout=300s", timeout=330)
        kubectl("scale", f"deployment/{APP}", f"--replicas={REPLICAS}", timeout=60)
        rollout_restart_and_wait(timeout=300)
        wait_for_healthy(timeout=180)
        return
    run(
        ["docker", "build", "-f", "deploy/kind/Dockerfile", "-t", IMAGE, "."],
        timeout=900,
    )
    run(["kind", "delete", "cluster", "--name", CLUSTER], timeout=300, check=False)
    run(
        [
            "kind",
            "create",
            "cluster",
            "--name",
            CLUSTER,
            "--config",
            "deploy/kind/kind-config.yaml",
            "--wait",
            "180s",
        ],
        timeout=600,
    )
    run(["kind", "load", "docker-image", IMAGE, "--name", CLUSTER], timeout=600)
    run(["kubectl", "--context", CONTEXT, "create", "namespace", NAMESPACE], timeout=60)
    run(["kubectl", "--context", CONTEXT, "apply", "-k", "deploy/kind"], timeout=120)
    kubectl("rollout", "status", f"deployment/{SINK_DEPLOYMENT}", "--timeout=300s", timeout=330)
    kubectl("rollout", "status", "deployment/deferd-e2e-redis", "--timeout=300s", timeout=330)
    kubectl("rollout", "status", f"deployment/{APP}", "--timeout=300s", timeout=330)
    wait_for_healthy(timeout=180)


def tear_down() -> None:
    run(["kind", "delete", "cluster", "--name", CLUSTER], timeout=300, check=False)


def collect_diagnostics(out: Path) -> None:
    """Best effort: logs, descriptions and events for a post-mortem. Never raises."""
    out.mkdir(parents=True, exist_ok=True)

    def save(name: str, cmd: list[str]) -> None:
        try:
            result = run(cmd, timeout=120, check=False)
            (out / name).write_text(result.stdout + result.stderr, encoding="utf-8")
        except (subprocess.SubprocessError, OSError):
            pass

    base = ["kubectl", "--context", CONTEXT, "-n", NAMESPACE]
    save("pods.txt", [*base, "get", "pods", "-o", "wide"])
    save("events.txt", [*base, "get", "events", "--sort-by=.lastTimestamp"])
    save("describe-pods.txt", [*base, "describe", "pods"])
    try:
        names = run(
            [*base, "get", "pods", "-o", "jsonpath={.items[*].metadata.name}"],
            timeout=60,
            check=False,
        ).stdout.split()
    except (subprocess.SubprocessError, OSError):
        names = []
    for name in names:
        save(f"{name}.log", [*base, "logs", name, "--all-containers", "--tail=-1"])
        save(f"{name}.previous.log", [*base, "logs", name, "--previous", "--tail=-1"])
    try:
        (out / "sink-runs.json").write_text(json.dumps(sink_runs(), indent=1), encoding="utf-8")
    except (subprocess.SubprocessError, OSError, ValueError, AssertionError):
        pass
    save("kind-export.txt", ["kind", "export", "logs", str(out / "kind"), "--name", CLUSTER])


# ------------------------------------------------------------------ pods


@dataclass(frozen=True)
class Pod:
    name: str
    node: str
    ready: bool
    terminating: bool


def list_pods() -> list[Pod]:
    doc = json.loads(kubectl("get", "pods", "-l", APP_SELECTOR, "-o", "json").stdout)
    pods: list[Pod] = []
    for item in doc["items"]:
        conditions = item.get("status", {}).get("conditions", [])
        ready = any(c["type"] == "Ready" and c["status"] == "True" for c in conditions)
        pods.append(
            Pod(
                name=item["metadata"]["name"],
                node=item["spec"].get("nodeName", ""),
                ready=ready,
                terminating="deletionTimestamp" in item["metadata"],
            )
        )
    return pods


def usable_pods() -> list[Pod]:
    return [p for p in list_pods() if p.ready and not p.terminating]


def is_healthy(replicas: int = REPLICAS) -> bool:
    """Exactly `replicas` pods, all ready, none terminating, each answering /readyz with 200,
    and each seeing all of them alive."""
    pods = list_pods()
    if len(pods) != replicas or not all(p.ready and not p.terminating for p in pods):
        return False
    if not all(admin_get(p.name, "/readyz")[0] == 200 for p in pods):
        return False
    names = {p.name for p in pods}
    for pod in pods:
        members = admin_json(pod.name, "/debug/members")["members"]
        alive = {m["member_id"] for m in members if m["state"] == "alive"}
        if not names <= alive:
            return False
    return True


def wait_for_healthy(*, timeout: float, replicas: int = REPLICAS) -> None:
    wait_until(
        lambda: is_healthy(replicas),
        timeout=timeout,
        what=f"{replicas} ready pods answering /readyz, all alive in every view",
    )


def scale(replicas: int, *, timeout: float = 300) -> None:
    kubectl("scale", f"deployment/{APP}", f"--replicas={replicas}")
    wait_for_healthy(timeout=timeout, replicas=replicas)


def job_counts() -> dict[str, Any]:
    """Each pod's /debug/jobs summary, keyed by pod name."""
    return {p.name: admin_json(p.name, "/debug/jobs") for p in usable_pods()}


def fully_replicated() -> bool:
    """No pod reports a job with fewer copies than its policy wants."""
    return all(doc.get("under_replicated", 0) == 0 for doc in job_counts().values())


# ------------------------------------------------------------------ node-level faults
# Each kind node is a Docker container, so a node can be killed, restarted or cut off the
# network exactly as a VM would be: everything on it stops at once, with no warning.


def worker_nodes() -> list[str]:
    out = run(["kind", "get", "nodes", "--name", CLUSTER], timeout=60).stdout.split()
    return sorted(n for n in out if "control-plane" not in n)


def node_ready(node: str) -> bool:
    doc = json.loads(
        run(["kubectl", "--context", CONTEXT, "get", "node", node, "-o", "json"], timeout=60).stdout
    )
    conditions = doc.get("status", {}).get("conditions", [])
    return any(c["type"] == "Ready" and c["status"] == "True" for c in conditions)


def kill_node(node: str) -> None:
    """Hard power-off: SIGKILL the node container. Every pod on it dies at once."""
    run(["docker", "kill", node], timeout=120)


def start_node(node: str, *, timeout: float = 300) -> None:
    run(["docker", "start", node], timeout=120)
    wait_until(lambda: node_ready(node), timeout=timeout, what=f"node {node} Ready again")


def disconnect_node(node: str) -> None:
    """Cut the node off the cluster network. Its pods keep running, unable to reach anyone."""
    run(["docker", "network", "disconnect", "kind", node], timeout=120)


def reconnect_node(node: str, *, timeout: float = 300) -> None:
    run(["docker", "network", "connect", "kind", node], timeout=120)
    wait_until(lambda: node_ready(node), timeout=timeout, what=f"node {node} Ready again")


def crash_process(pod: Pod) -> None:
    """SIGKILL the deferd process from the node, like an OOM kill. Kubernetes restarts the
    container in the same pod (same name and IP, new incarnation)."""
    run(["docker", "exec", pod.node, "pkill", "-9", "-f", "deferd run"], timeout=60)


def restart_count(pod_name: str) -> int:
    doc = json.loads(kubectl("get", "pod", pod_name, "-o", "json").stdout)
    statuses = doc.get("status", {}).get("containerStatuses", [])
    return sum(int(s.get("restartCount", 0)) for s in statuses)


# ------------------------------------------------------------------ HTTP through kubectl exec

_FETCH = """\
import sys, urllib.request, urllib.error
try:
    r = urllib.request.urlopen(sys.argv[1], timeout=5)
    print(r.status)
    print(r.read().decode())
except urllib.error.HTTPError as e:
    print(e.code)
    print(e.read().decode())
"""


def _exec_fetch(target: str, url: str) -> tuple[int, str]:
    result = kubectl("exec", target, "--", "python", "-c", _FETCH, url, timeout=30)
    status, _, body = result.stdout.partition("\n")
    return int(status), body


def admin_get(pod: str, path: str) -> tuple[int, str]:
    """GET http://127.0.0.1:9090<path> from inside `pod`. Returns (status, body)."""
    return _exec_fetch(pod, f"http://127.0.0.1:{ADMIN_PORT}{path}")


def admin_json(pod: str, path: str) -> Any:
    status, body = admin_get(pod, path)
    if status != 200:
        raise AssertionError(f"{pod} GET {path} -> {status}: {body[:300]}")
    return json.loads(body)


def sink_runs() -> dict[str, list[str]]:
    """Every recorded run: job id -> the pods that ran it, one entry per run."""
    status, body = _exec_fetch(f"deployment/{SINK_DEPLOYMENT}", "http://127.0.0.1:8080/runs")
    if status != 200:
        raise AssertionError(f"sink /runs -> {status}")
    return json.loads(body)["runs"]


# ------------------------------------------------------------------ scheduling


def schedule_batch(
    pod: str, *, batch: str, count: int, delay: float, durability: str | None = None
) -> list[str]:
    """Schedule `count` jobs through `pod`'s local scheduler. Returns the acknowledged job ids.

    A failure part-way (the pod was killed, say) still returns the ids printed before it. The
    script prints an id only after `schedule()` returned, so every id here was acknowledged.
    """
    cmd = [
        "kubectl", "--context", CONTEXT, "-n", NAMESPACE, "exec", pod, "--",
        "python", "-m", "e2eapp.schedule",
        "--count", str(count), "--delay", str(delay), "--batch", batch,
    ]  # fmt: skip
    if durability is not None:
        cmd += ["--durability", durability]
    try:
        out = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=60,
            check=False,
        ).stdout
    except subprocess.TimeoutExpired as exc:
        raw = exc.stdout
        out = raw.decode() if isinstance(raw, bytes) else (raw or "")
    return [line.split(" ", 1)[1].strip() for line in out.splitlines() if line.startswith("JOB ")]


class Loader(threading.Thread):
    """Schedules small batches of jobs, one `kubectl exec` at a time, until stopped."""

    def __init__(self, tag: str, *, batch_size: int = 5, delay: float = 20.0) -> None:
        super().__init__(daemon=True, name=f"loader-{tag}")
        self.tag = tag
        self.batch_size = batch_size
        self.delay = delay
        self.ids: list[str] = []
        self.failed_batches = 0
        self.halt = threading.Event()

    def run(self) -> None:
        n = 0
        while not self.halt.is_set():
            try:
                pods = usable_pods()
                if pods:
                    pod = pods[n % len(pods)]
                    ids = schedule_batch(
                        pod.name, batch=f"{self.tag}-{n}", count=self.batch_size, delay=self.delay
                    )
                    self.ids.extend(ids)
                    if len(ids) < self.batch_size:
                        self.failed_batches += 1
            except (subprocess.SubprocessError, OSError, ValueError, KeyError):
                self.failed_batches += 1
            n += 1
            self.halt.wait(0.5)

    def finish(self) -> list[str]:
        self.halt.set()
        self.join(timeout=120)
        return list(self.ids)


@dataclass(frozen=True)
class Outcome:
    scheduled: int
    missing: list[str]
    duplicates: dict[str, list[str]]

    def summary(self) -> str:
        return (
            f"scheduled={self.scheduled} missing={len(self.missing)} "
            f"duplicated_jobs={len(self.duplicates)} "
            f"extra_runs={sum(len(p) - 1 for p in self.duplicates.values())}"
        )


def settle_outcome(ids: Iterable[str], *, timeout: float) -> Outcome:
    """Wait until every id has run (or `timeout`), then count what ran."""
    wanted = list(ids)

    def all_ran() -> bool:
        runs = sink_runs()
        return all(job in runs for job in wanted)

    try:
        wait_until(all_ran, timeout=timeout, interval=5.0, what="every scheduled job to run")
    except AssertionError:
        pass  # report the real gap below instead of a bare timeout
    pause(10)  # let a late duplicate land before counting
    runs = sink_runs()
    return Outcome(
        scheduled=len(wanted),
        missing=[job for job in wanted if job not in runs],
        duplicates={job: runs[job] for job in wanted if len(runs.get(job, [])) > 1},
    )


def rollout_restart_and_wait(*, timeout: float) -> None:
    kubectl("rollout", "restart", f"deployment/{APP}")
    kubectl(
        "rollout", "status", f"deployment/{APP}", f"--timeout={int(timeout)}s", timeout=timeout + 30
    )


# ------------------------------------------------------------------ load generation

SINK_TARGET = f"deployment/{SINK_DEPLOYMENT}"
_PLACE_ON_CONTROL_PLANE = {
    "apiVersion": "v1",
    "spec": {
        "nodeSelector": {"node-role.kubernetes.io/control-plane": ""},
        "tolerations": [
            {
                "key": "node-role.kubernetes.io/control-plane",
                "operator": "Exists",
                "effect": "NoSchedule",
            }
        ],
    },
}

_POST = """\
import sys, urllib.request
req = urllib.request.Request(sys.argv[1], data=b"{}", method="POST")
r = urllib.request.urlopen(req, timeout=30)
print(r.status)
"""


def sink_reset() -> None:
    kubectl("exec", SINK_TARGET, "--", "python", "-c", _POST, "http://127.0.0.1:8080/reset")


def sink_report(tag: str) -> dict[str, Any]:
    status, body = _exec_fetch(SINK_TARGET, f"http://127.0.0.1:8080/report?tag={tag}")
    if status != 200:
        raise AssertionError(f"sink /report -> {status}")
    return json.loads(body)


def wait_report(tag: str, *, timeout: float, interval: float = 10.0) -> dict[str, Any]:
    """Poll the sink until every acknowledged job of ``tag`` finished, or ``timeout``."""
    report: dict[str, Any] = {}
    for _ in range(int(timeout / interval) + 1):
        try:
            report = sink_report(tag)
        except (subprocess.SubprocessError, OSError, ValueError, AssertionError):
            pause(interval)
            continue
        if report.get("acked") and report["missing"] == 0:
            pause(10)  # let a late duplicate land before the final count
            return sink_report(tag)
        pause(interval)
    return report


def start_loadgen(name: str, args: list[str]) -> None:
    """Run ``python -m e2eapp.loadgen <args>`` as a pod on the control-plane node, which the
    tests never kill, so the load keeps coming whatever happens to the workers."""
    kubectl("delete", "pod", name, "--ignore-not-found", "--wait=true", timeout=120)
    kubectl(
        "run", name, f"--image={IMAGE}", "--image-pull-policy=IfNotPresent", "--restart=Never",
        f"--overrides={json.dumps(_PLACE_ON_CONTROL_PLANE)}",
        "--command", "--", "python", "-m", "e2eapp.loadgen", *args,
    )  # fmt: skip


def loadgen_done(name: str) -> bool:
    phase = kubectl("get", "pod", name, "-o", "jsonpath={.status.phase}", check=False).stdout
    return phase in ("Succeeded", "Failed")


def wait_loadgen(name: str, *, timeout: float) -> dict[str, Any]:
    wait_until(
        lambda: loadgen_done(name), timeout=timeout, interval=5, what=f"load generator {name}"
    )
    logs = kubectl("logs", name, timeout=120).stdout
    kubectl("delete", "pod", name, "--ignore-not-found", "--wait=false", check=False)
    for line in logs.splitlines():
        if line.startswith("LOADGEN "):
            return json.loads(line[len("LOADGEN ") :])
    raise AssertionError(f"load generator {name} printed no result:\n{logs[-3000:]}")


def run_loadgen(name: str, args: list[str], *, timeout: float) -> dict[str, Any]:
    start_loadgen(name, args)
    return wait_loadgen(name, timeout=timeout)


def pod_memory_mib(pod: str) -> tuple[float, float]:
    """(current, peak) memory of the scheduler container, from its cgroup, in MiB."""
    out = kubectl(
        "exec", pod, "--", "sh", "-c",
        "cat /sys/fs/cgroup/memory.current; cat /sys/fs/cgroup/memory.peak 2>/dev/null || echo 0",
    ).stdout.split()  # fmt: skip
    return int(out[0]) / 2**20, int(out[1]) / 2**20


def log_dir() -> Path:
    return Path(os.environ.get("DEFERD_E2E_LOGS", REPO / "build" / "e2e-logs"))


def count_log_lines(pattern: str) -> int:
    """Lines containing ``pattern`` across every collected pod log so far."""
    total = 0
    for path in log_dir().glob("*.log"):
        with path.open("rb") as f:
            total += sum(1 for line in f if pattern.encode() in line)
    return total


class LogCollector(threading.Thread):
    """Streams every app pod's logs to `<out>/<pod>.log` from the moment it appears, so the
    logs of pods that get deleted (rolling deploys, kills, dead nodes) survive for debugging."""

    def __init__(self, out: Path) -> None:
        super().__init__(daemon=True, name="log-collector")
        self.out = out
        self.halt = threading.Event()
        self._procs: dict[str, subprocess.Popen[bytes]] = {}

    def run(self) -> None:
        self.out.mkdir(parents=True, exist_ok=True)
        while not self.halt.is_set():
            try:
                names = [p.name for p in list_pods()]
            except (subprocess.SubprocessError, OSError, ValueError, KeyError):
                names = []
            for name in names:
                proc = self._procs.get(name)
                if proc is not None and proc.poll() is None:
                    continue
                # (Re)attach: also after a container restart. --since-time isn't needed:
                # appending a repeated prefix is harmless for reading.
                with (self.out / f"{name}.log").open("ab") as sink:
                    self._procs[name] = subprocess.Popen(
                        ["kubectl", "--context", CONTEXT, "-n", NAMESPACE, "logs", "-f",
                         "--timestamps", name],
                        stdout=sink, stderr=subprocess.DEVNULL,
                    )  # fmt: skip
            self.halt.wait(1.0)

    def stop(self) -> None:
        self.halt.set()
        self.join(timeout=10)
        for proc in self._procs.values():
            proc.terminate()


def env_flag(name: str) -> bool:
    return os.environ.get(name) == "1"
