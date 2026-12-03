"""Finding peers in Kubernetes: list the pods with our label, then watch for changes.

Needs the `deferd[kubernetes]` extra (lightkube). lightkube is only imported inside
LightkubePodSource, so `import deferd` works without it. Everything else works on PodRecord /
NodeRecord and a small PodSource interface, which tests replace with a fake.

- This pod's identity comes from the downward API: DEFERD_POD_NAME, DEFERD_POD_NAMESPACE,
  DEFERD_POD_IP, DEFERD_NODE_NAME.
- Peers are running pods with an IP, ready or not: a pod that isn't ready yet (still starting,
  or failing its readiness probe) still holds jobs and must be talked to.
- A pod with deletionTimestamp set is leaving.
- When the watch's resource version expires (410 Gone), list again and keep watching.
- Zones come from the node's topology.kubernetes.io/zone label, when we may read nodes.
"""

import importlib
import logging
import os
import random
import re
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from deferd.clock import Clock
from deferd.cluster.discovery.base import Discovery, Peer
from deferd.errors import ConfigurationError

log = logging.getLogger("deferd.cluster.discovery.kubernetes")

ZONE_LABEL = "topology.kubernetes.io/zone"
NODE_ACCESS_RETRY = timedelta(minutes=10)  # after a 403 on nodes, try again this often
ENV_POD_NAME = "DEFERD_POD_NAME"
ENV_POD_NAMESPACE = "DEFERD_POD_NAMESPACE"
ENV_POD_IP = "DEFERD_POD_IP"
ENV_NODE_NAME = "DEFERD_NODE_NAME"


@dataclass(frozen=True, slots=True)
class PodRecord:
    name: str
    ip: str | None
    phase: str | None
    node_name: str | None
    labels: dict[str, str] = field(default_factory=dict)
    deletion_timestamp: str | None = None
    ports: dict[str, int] = field(default_factory=dict)  # named container ports
    ready: bool = False


@dataclass(frozen=True, slots=True)
class NodeRecord:
    name: str
    zone: str | None
    ready: bool


@dataclass(frozen=True, slots=True)
class PodEvent:
    type: str  # "ADDED", "MODIFIED" or "DELETED"
    pod: PodRecord
    resource_version: str | None = None


class ResourceExpired(Exception):
    """The watch's resource version is too old (HTTP 410 Gone). List again."""


class Forbidden(Exception):
    """The API refused the request (HTTP 403): a missing RBAC permission."""


def no_pod_access(namespace: str, error: Forbidden) -> ConfigurationError:
    """The startup error when this pod may not read pods: says what RBAC to add."""
    # the API names the account in its message: User "system:serviceaccount:<ns>:<name>"
    found = re.search(r"system:serviceaccount:[^:\s\"]+:([^\s\"]+)", str(error))
    account = f"service account {found.group(1)!r}" if found else "this pod's service account"
    return ConfigurationError(
        f"deferd can't read pods in namespace {namespace!r}: the Kubernetes API refused it (403) "
        f"for {account}. deferd needs 'get', 'list' and 'watch' on pods to find its peers. Add a "
        "ServiceAccount, a Role and a RoleBinding (see deploy/kubernetes/rbac.yaml) and set "
        f"serviceAccountName in the Deployment. API said: {error}"
    )


def _is_ready(status: dict) -> bool:
    conditions = status.get("conditions") or []
    return any(c.get("type") == "Ready" and c.get("status") == "True" for c in conditions)


def pod_from_dict(d: dict) -> PodRecord:
    """A Kubernetes Pod, as a plain JSON dict, to a PodRecord."""
    meta = d.get("metadata") or {}
    spec = d.get("spec") or {}
    status = d.get("status") or {}
    ports = {}
    for container in spec.get("containers") or []:
        for port in container.get("ports") or []:
            if port.get("name") and port.get("containerPort") is not None:
                ports.setdefault(str(port["name"]), int(port["containerPort"]))
    return PodRecord(
        name=str(meta.get("name", "")),
        ip=status.get("podIP") or None,
        phase=status.get("phase"),
        node_name=spec.get("nodeName") or None,
        labels=dict(meta.get("labels") or {}),
        deletion_timestamp=meta.get("deletionTimestamp") or None,
        ports=ports,
        ready=_is_ready(status),
    )


def node_from_dict(d: dict) -> NodeRecord:
    meta = d.get("metadata") or {}
    labels = meta.get("labels") or {}
    return NodeRecord(
        name=str(meta.get("name", "")),
        zone=labels.get(ZONE_LABEL),
        ready=_is_ready(d.get("status") or {}),
    )


def pod_revision(labels: dict[str, str]) -> str | None:
    """The pod template revision: a Deployment sets pod-template-hash, a StatefulSet
    controller-revision-hash."""
    return labels.get("pod-template-hash") or labels.get("controller-revision-hash")


def parse_selector(selector: str) -> dict[str, str]:
    """ "app=web,tier=jobs" -> {"app": "web", "tier": "jobs"}. Only key=value is supported."""
    labels = {}
    for part in selector.split(","):
        part = part.strip()
        if not part:
            continue
        key, sep, value = part.partition("=")
        if not sep or key.endswith(("!", "<", ">")) or " " in part:
            raise ConfigurationError(f"unsupported label selector {selector!r}: use key=value")
        labels[key.strip()] = value.lstrip("=").strip()
    return labels


class PodSource:
    """The few Kubernetes API calls discovery needs."""

    async def get_pod(self, name: str) -> PodRecord | None:
        raise NotImplementedError

    async def list_pods(self, selector: str) -> tuple[list[PodRecord], str]:
        """The matching pods and the list's resource version."""
        raise NotImplementedError

    def watch_pods(self, selector: str, resource_version: str) -> AsyncIterator[PodEvent]:
        """Raises ResourceExpired on 410. May end normally (server-side timeout)."""
        raise NotImplementedError

    async def get_node(self, name: str) -> NodeRecord | None:
        """Raises Forbidden when we may not read nodes."""
        raise NotImplementedError


class LightkubePodSource(PodSource):
    """PodSource on lightkube's async client. lightkube objects become plain dicts at once."""

    def __init__(self, namespace: str) -> None:
        self.namespace = namespace
        self.client: Any = None

    def _load(self) -> Any:
        if self.client is None:
            try:
                lightkube = importlib.import_module("lightkube")
                self.core = importlib.import_module("lightkube.resources.core_v1")
                self.errors = importlib.import_module("lightkube.core.exceptions")
            except ImportError as e:
                raise ConfigurationError(
                    "Kubernetes discovery needs lightkube: pip install 'deferd[kubernetes]'"
                ) from e
            self.client = lightkube.AsyncClient(namespace=self.namespace)
        return self.client

    def _status(self, e: Exception) -> int:
        if isinstance(e, self.errors.ApiError):
            return int(e.status.code or 0)  # type: ignore[attr-defined]
        return 0

    def _translate(self, e: Exception) -> Exception:
        status = self._status(e)
        if status == 410:
            return ResourceExpired(str(e))
        if status == 403:
            return Forbidden(str(e))
        return e

    async def get_pod(self, name: str) -> PodRecord | None:
        client = self._load()
        try:
            pod = await client.get(self.core.Pod, name, namespace=self.namespace)
        except Exception as e:
            if self._status(e) == 404:
                return None
            raise self._translate(e) from e
        return pod_from_dict(pod.to_dict())

    async def list_pods(self, selector: str) -> tuple[list[PodRecord], str]:
        client = self._load()
        items = client.list(
            self.core.Pod, namespace=self.namespace, labels=parse_selector(selector)
        )
        pods = []
        try:
            async for pod in items:
                pods.append(pod_from_dict(pod.to_dict()))
            try:
                version = str(items.resourceVersion)
            except Exception:  # nothing was read yet; watch from "now"
                version = ""
        except Exception as e:
            raise self._translate(e) from e
        return pods, version

    async def watch_pods(self, selector: str, resource_version: str) -> AsyncIterator[PodEvent]:
        client = self._load()
        stream = client.watch(
            self.core.Pod,
            namespace=self.namespace,
            labels=parse_selector(selector),
            resource_version=resource_version or None,
            server_timeout=300,
        )
        try:
            async for op, pod in stream:
                if op in ("ADDED", "MODIFIED", "DELETED"):
                    version = getattr(getattr(pod, "metadata", None), "resourceVersion", None)
                    yield PodEvent(op, pod_from_dict(pod.to_dict()), version)
        except Exception as e:
            raise self._translate(e) from e

    async def get_node(self, name: str) -> NodeRecord | None:
        client = self._load()
        try:
            node = await client.get(self.core.Node, name)
        except Exception as e:
            if self._status(e) == 404:
                return None
            raise self._translate(e) from e
        return node_from_dict(node.to_dict())


@dataclass(frozen=True, slots=True)
class Identity:
    pod_name: str
    namespace: str
    pod_ip: str
    node_name: str


def read_identity(environ: dict[str, str] | None = None) -> Identity:
    env = os.environ if environ is None else environ
    names = (ENV_POD_NAME, ENV_POD_NAMESPACE, ENV_POD_IP, ENV_NODE_NAME)
    missing = [name for name in names if not env.get(name)]
    if missing:
        raise ConfigurationError(
            "not running in Kubernetes, or the downward API env vars are not set: "
            f"missing {', '.join(missing)}"
        )
    return Identity(env[ENV_POD_NAME], env[ENV_POD_NAMESPACE], env[ENV_POD_IP], env[ENV_NODE_NAME])


def retry_delay(attempt: int, rng: random.Random) -> timedelta:
    """1 s, 2 s, 4 s, ... up to 30 s, with jitter."""
    seconds = min(30.0, 2.0 ** min(attempt, 16)) * rng.uniform(0.5, 1.0)
    return timedelta(seconds=seconds)


async def pod_stream(
    source: PodSource, selector: str, clock: Clock, rng: random.Random
) -> AsyncIterator[dict[str, PodRecord]]:
    """Yield all matching pods by name, after the first list and after every change. Never ends.

    410 Gone: list again. Any other error: wait a bit, then list again.
    """
    attempt = 0
    while True:
        try:
            pods, version = await source.list_pods(selector)
            current = {pod.name: pod for pod in pods}
            yield dict(current)
            got_event = False
            async for event in source.watch_pods(selector, version):
                got_event = True
                attempt = 0
                if event.type == "DELETED":
                    current.pop(event.pod.name, None)
                else:
                    current[event.pod.name] = event.pod
                yield dict(current)
            if not got_event:  # the watch ended at once; don't spin
                await clock.sleep_until(clock.now() + retry_delay(attempt, rng))
                attempt += 1
        except ResourceExpired:
            log.info("pod watch expired (410 Gone); listing again")
        except Forbidden as e:
            log.error(
                "not allowed to list or watch pods (403): peers are not discovered until the "
                "Role grants 'list' and 'watch' on pods (see deploy/kubernetes/rbac.yaml); "
                "retrying (%s)",
                e,
            )
            await clock.sleep_until(clock.now() + retry_delay(attempt, rng))
            attempt += 1
        except Exception as e:
            log.warning("pod watch failed (%s: %s); retrying", type(e).__name__, e)
            await clock.sleep_until(clock.now() + retry_delay(attempt, rng))
            attempt += 1


class KubernetesDiscovery(Discovery):
    def __init__(
        self,
        clock: Clock,
        source: PodSource | None = None,
        label_selector: str | None = None,  # default: app=<this pod's app label>
        port_name: str = "deferd",
        rng: random.Random | None = None,
        identity: Identity | None = None,
        node_poll_interval: timedelta = timedelta(seconds=10),
    ) -> None:
        self.clock = clock
        self.source = source
        self.selector = label_selector
        self.port_name = port_name
        self.rng = rng or random.Random()
        self.identity = identity
        self.node_poll_interval = node_poll_interval
        self.zones: dict[str, str | None] = {}  # node -> zone
        self.nodes_denied_until: datetime | None = None  # after a 403 on nodes: retry after this
        self.nodes_denial_logged = False
        self.pods: dict[str, PodRecord] = {}  # the latest pod list, by name

    def me(self) -> Identity:
        if self.identity is None:
            self.identity = read_identity()
        return self.identity

    def api(self) -> PodSource:
        if self.source is None:
            self.source = LightkubePodSource(self.me().namespace)
        return self.source

    async def label_selector(self) -> str:
        """The selector to watch: the one given, or app=<this pod's app label>."""
        if self.selector:
            return self.selector
        pod = await self.own_pod()
        app = pod.labels.get("app") if pod is not None else None
        if not app:
            raise ConfigurationError(
                f"can't work out which pods are peers: pod {self.me().pod_name!r} has no 'app' "
                "label. Pass label_selector."
            )
        self.selector = f"app={app}"
        return self.selector

    async def fingerprint(self) -> str | None:
        return f"{self.me().namespace}/{await self.label_selector()}"

    async def description(self) -> str:
        return f"kubernetes namespace {self.me().namespace}, pods {await self.label_selector()}"

    def may_read_nodes(self) -> bool:
        """False for a while after the API refused to show us nodes."""
        return self.nodes_denied_until is None or self.clock.now() >= self.nodes_denied_until

    def nodes_denied(self) -> None:
        # Node access is optional, so this is said once, not as a warning.
        self.nodes_denied_until = self.clock.now() + NODE_ACCESS_RETRY
        if not self.nodes_denial_logged:
            self.nodes_denial_logged = True
            log.info(
                "not allowed to read nodes (403): zone-aware placement and node-readiness "
                "checks are off. They are optional; grant 'get' on nodes to turn them on (see "
                "deploy/kubernetes/rbac.yaml). Trying again every %d minutes.",
                NODE_ACCESS_RETRY.total_seconds() // 60,
            )

    def nodes_allowed(self) -> None:
        if self.nodes_denied_until is not None:
            log.info("allowed to read nodes now: zones and node-readiness checks are on")
        self.nodes_denied_until = None

    async def zone_of(self, node: str | None) -> str | None:
        if node is None or not self.may_read_nodes():
            return None
        if node in self.zones:
            return self.zones[node]
        try:
            record = await self.api().get_node(node)
        except Forbidden:
            self.nodes_denied()
            return None
        except Exception as e:
            log.warning("reading node %s failed (%s); no zone for now", node, e)
            return None
        self.nodes_allowed()
        zone = record.zone if record is not None else None
        self.zones[node] = zone
        return zone

    async def own_pod(self) -> PodRecord | None:
        """This pod's record. Without permission to read pods, an error that says what to add."""
        try:
            return await self.api().get_pod(self.me().pod_name)
        except Forbidden as e:
            raise no_pod_access(self.me().namespace, e) from e

    async def self_info(self) -> Peer:
        me = self.me()
        pod = await self.own_pod()
        port = pod.ports.get(self.port_name) if pod is not None else None
        if port is None:
            raise ConfigurationError(
                f"pod {me.pod_name!r} has no container port named {self.port_name!r}"
            )
        return Peer(
            member_id=me.pod_name,
            address=f"{me.pod_ip}:{port}",
            node=me.node_name,
            zone=await self.zone_of(me.node_name),
            revision=pod_revision(pod.labels) if pod is not None else None,
            leaving=pod is not None and pod.deletion_timestamp is not None,
        )

    async def to_peer(self, pod: PodRecord) -> Peer | None:
        if not pod.ip or pod.phase != "Running":
            return None
        port = pod.ports.get(self.port_name)
        if port is None:
            log.warning("pod %s has no container port named %r; skipping", pod.name, self.port_name)
            return None
        return Peer(
            member_id=pod.name,
            address=f"{pod.ip}:{port}",
            node=pod.node_name,
            zone=await self.zone_of(pod.node_name),
            revision=pod_revision(pod.labels),
            leaving=pod.deletion_timestamp is not None,
        )

    async def watch(self) -> AsyncIterator[list[Peer]]:
        selector = await self.label_selector()
        last = None
        async for pods in pod_stream(self.api(), selector, self.clock, self.rng):
            self.pods = pods
            peers = []
            for pod in pods.values():
                peer = await self.to_peer(pod)
                if peer is not None:
                    peers.append(peer)
            peers.sort(key=lambda p: p.member_id)
            if peers != last:
                last = peers
                yield peers

    async def watch_nodes(self, on_not_ready: Callable[[str], None]) -> None:
        """Every node_poll_interval, check the nodes our peers run on.

        For each pod on a node that isn't Ready, call `on_not_ready(pod_name)`. Membership then
        suspects it right away instead of waiting for heartbeats to time out.
        """
        while True:
            await self.clock.sleep_until(self.clock.now() + self.node_poll_interval)
            if not self.may_read_nodes():
                continue
            pods_by_node: dict[str, list[str]] = {}
            for pod in self.pods.values():
                if pod.node_name:
                    pods_by_node.setdefault(pod.node_name, []).append(pod.name)
            for node, pod_names in pods_by_node.items():
                try:
                    record = await self.api().get_node(node)
                except Forbidden:
                    self.nodes_denied()
                    break  # try again after NODE_ACCESS_RETRY

                except Exception as e:
                    log.warning("reading node %s failed (%s)", node, e)
                    continue
                self.nodes_allowed()
                if record is not None and not record.ready:
                    for name in pod_names:
                        on_not_ready(name)
