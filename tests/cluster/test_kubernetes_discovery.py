import asyncio
import random
from collections.abc import AsyncIterator
from typing import Any

import pytest

from deferd.cluster.discovery.base import Peer
from deferd.cluster.discovery.kubernetes import (
    Forbidden,
    KubernetesDiscovery,
    NodeRecord,
    PodEvent,
    PodRecord,
    PodSource,
    ResourceExpired,
    node_from_dict,
    pod_from_dict,
)
from deferd.errors import ConfigurationError
from deferd.testing import FakeClock

Scripted = PodEvent | Exception | None  # None ends the watch normally

# what the Kubernetes API says when the pod's account has no Role for pods
POD_403 = (
    'pods "web-0" is forbidden: User "system:serviceaccount:prod:default" cannot get resource '
    '"pods" in API group "" in the namespace "prod"'
)


def pod(
    name: str,
    ip: str | None = None,
    phase: str | None = "Running",
    node: str | None = "n1",
    ports: dict[str, int] | None = None,
    labels: dict[str, str] | None = None,
    deleting: bool = False,
    ready: bool = True,
) -> PodRecord:
    return PodRecord(
        name=name,
        ip=ip or f"10.0.0.{abs(hash(name)) % 200 + 1}",
        phase=phase,
        node_name=node,
        labels={"app": "web"} if labels is None else labels,
        deletion_timestamp="2026-01-01T00:00:00Z" if deleting else None,
        ports={"deferd": 7946} if ports is None else ports,
        ready=ready,
    )


class FakeSource(PodSource):
    def __init__(self, pods: list[PodRecord] | None = None) -> None:
        self.pods = {p.name: p for p in pods or []}
        self.nodes: dict[str, NodeRecord] = {}
        self.nodes_forbidden = False
        self.pod_403: str | None = None  # set: reading pods is forbidden with this message
        self.node_reads = 0
        self.list_errors: list[Exception] = []
        self.list_calls = 0
        self.watch_rvs: list[str] = []
        self.script: asyncio.Queue[Scripted] = asyncio.Queue()
        self.rv = 1

    async def get_pod(self, name: str) -> PodRecord | None:
        if self.pod_403 is not None:
            raise Forbidden(self.pod_403)
        return self.pods.get(name)

    async def list_pods(self, selector: str) -> tuple[list[PodRecord], str]:
        self.list_calls += 1
        if self.list_errors:
            raise self.list_errors.pop(0)
        return list(self.pods.values()), str(self.rv)

    async def watch_pods(self, selector: str, resource_version: str) -> AsyncIterator[PodEvent]:
        self.watch_rvs.append(resource_version)
        while True:
            item = await self.script.get()
            if item is None:
                return
            if isinstance(item, Exception):
                raise item
            yield item

    async def get_node(self, name: str) -> NodeRecord | None:
        self.node_reads += 1
        if self.nodes_forbidden:
            raise Forbidden("nodes is forbidden")
        return self.nodes.get(name)


def make(
    source: FakeSource, clock: FakeClock | None = None, **kw: Any
) -> tuple[KubernetesDiscovery, FakeClock]:
    clock = clock or FakeClock()
    d = KubernetesDiscovery(
        clock,
        source,
        label_selector=kw.pop("label_selector", "app=web"),
        rng=random.Random(1),
        **kw,
    )
    return d, clock


@pytest.fixture
def k8s_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DEFERD_POD_NAME", "web-0")
    monkeypatch.setenv("DEFERD_POD_NAMESPACE", "prod")
    monkeypatch.setenv("DEFERD_POD_IP", "10.0.0.9")
    monkeypatch.setenv("DEFERD_NODE_NAME", "n1")


async def settle(clock: FakeClock) -> None:
    await clock.settle()


async def next_snapshot(it: AsyncIterator[list[Peer]], clock: FakeClock) -> list[Peer]:
    task = asyncio.ensure_future(anext(it))
    await clock.settle()
    assert task.done(), "no snapshot was emitted"
    return task.result()


# self identity


async def test_self_info_from_env_and_own_pod(k8s_env: None) -> None:
    src = FakeSource([pod("web-0", ip="10.0.0.9")])
    src.nodes["n1"] = NodeRecord("n1", zone="eu-a", ready=True)
    d, _ = make(src)
    info = await d.self_info()
    assert (info.member_id, info.address, info.node, info.zone) == (
        "web-0",
        "10.0.0.9:7946",
        "n1",
        "eu-a",
    )


@pytest.mark.parametrize(
    "missing",
    ["DEFERD_POD_NAME", "DEFERD_POD_NAMESPACE", "DEFERD_POD_IP", "DEFERD_NODE_NAME"],
)
async def test_missing_env_is_a_clear_configuration_error(
    k8s_env: None, monkeypatch: pytest.MonkeyPatch, missing: str
) -> None:
    monkeypatch.delenv(missing)
    d, _ = make(FakeSource())
    with pytest.raises(ConfigurationError, match=f"not running in Kubernetes.*{missing}"):
        await d.self_info()


async def test_default_selector_is_the_own_app_label(k8s_env: None) -> None:
    src = FakeSource([pod("web-0", labels={"app": "billing"})])
    d = KubernetesDiscovery(FakeClock(), src, rng=random.Random(1))
    assert await d.label_selector() == "app=billing"


async def test_default_selector_without_app_label_is_an_error(k8s_env: None) -> None:
    d = KubernetesDiscovery(
        FakeClock(), FakeSource([pod("web-0", labels={})]), rng=random.Random(1)
    )
    with pytest.raises(ConfigurationError, match="app"):
        await d.label_selector()


async def test_no_permission_to_read_pods_says_which_rbac_to_add(k8s_env: None) -> None:
    src = FakeSource([pod("web-0")])
    src.pod_403 = POD_403
    d, _ = make(src)
    with pytest.raises(ConfigurationError) as raised:
        await d.self_info()
    message = str(raised.value)
    assert "namespace 'prod'" in message
    assert "service account 'default'" in message
    assert "'get', 'list' and 'watch' on pods" in message
    assert "deploy/kubernetes/rbac.yaml" in message and "serviceAccountName" in message
    assert POD_403 in message  # the API's own words are kept


async def test_no_permission_for_the_default_selector_is_the_same_error(k8s_env: None) -> None:
    src = FakeSource([pod("web-0")])
    src.pod_403 = POD_403
    d = KubernetesDiscovery(FakeClock(), src, rng=random.Random(1))
    with pytest.raises(ConfigurationError, match=r"rbac\.yaml"):
        await d.label_selector()


async def test_unknown_account_in_the_403_still_gives_the_hint(k8s_env: None) -> None:
    src = FakeSource([pod("web-0")])
    src.pod_403 = "forbidden"
    d, _ = make(src)
    with pytest.raises(ConfigurationError, match="this pod's service account"):
        await d.self_info()


# peers


async def test_peers_include_not_ready_pods_but_not_ipless_or_non_running(k8s_env: None) -> None:
    src = FakeSource(
        [
            pod("a", ip="10.0.0.1", ready=True),
            pod("b", ip="10.0.0.2", ready=False),  # not ready, but still a member
            pod("pending", phase="Pending"),
            pod("done", phase="Succeeded"),
        ]
    )
    src.pods["noip"] = PodRecord(
        "noip", None, "Running", "n1", {"app": "web"}, None, {"deferd": 7946}, False
    )
    d, clock = make(src)
    snap = await next_snapshot(d.watch(), clock)
    assert [(p.member_id, p.address) for p in snap] == [
        ("a", "10.0.0.1:7946"),
        ("b", "10.0.0.2:7946"),
    ]


async def test_deletion_timestamp_marks_leaving_and_node_is_reported(k8s_env: None) -> None:
    src = FakeSource([pod("a", node="n1"), pod("b", node="n2", deleting=True)])
    d, clock = make(src)
    snap = await next_snapshot(d.watch(), clock)
    by_id = {p.member_id: p for p in snap}
    assert not by_id["a"].leaving and by_id["a"].node == "n1"
    assert by_id["b"].leaving and by_id["b"].node == "n2"


async def test_revision_comes_from_pod_template_hash_then_controller_revision_hash(
    k8s_env: None,
) -> None:
    both = {"app": "web", "pod-template-hash": "abc", "controller-revision-hash": "x"}
    src = FakeSource(
        [
            pod("a", labels={"app": "web", "pod-template-hash": "abc"}),
            pod("b", labels={"app": "web", "controller-revision-hash": "web-7"}),
            pod("c", labels=both),
            pod("d", labels={"app": "web"}),
        ]
    )
    d, clock = make(src)
    snap = await next_snapshot(d.watch(), clock)
    assert {p.member_id: p.revision for p in snap} == {
        "a": "abc",
        "b": "web-7",
        "c": "abc",
        "d": None,
    }


async def test_self_info_has_the_revision(k8s_env: None) -> None:
    src = FakeSource([pod("web-0", labels={"app": "web", "pod-template-hash": "abc"})])
    d, _ = make(src)
    assert (await d.self_info()).revision == "abc"


async def test_address_uses_the_named_port(k8s_env: None) -> None:
    src = FakeSource(
        [
            pod("a", ip="10.0.0.1", ports={"http": 80, "cluster": 9000}),
            pod("b", ip="10.0.0.2", ports={"http": 80}),  # no such port: skipped
        ]
    )
    d, clock = make(src, port_name="cluster")
    snap = await next_snapshot(d.watch(), clock)
    assert [(p.member_id, p.address) for p in snap] == [("a", "10.0.0.1:9000")]


def test_pod_from_dict_reads_ports_ready_and_deletion() -> None:
    rec = pod_from_dict(
        {
            "metadata": {
                "name": "x",
                "labels": {"app": "web"},
                "deletionTimestamp": "2026-01-01T00:00:00Z",
            },
            "spec": {
                "nodeName": "n1",
                "containers": [{"ports": [{"name": "deferd", "containerPort": 7946}]}],
            },
            "status": {
                "podIP": "10.1.1.1",
                "phase": "Running",
                "conditions": [{"type": "Ready", "status": "False"}],
            },
        }
    )
    assert rec.ip == "10.1.1.1" and rec.ports == {"deferd": 7946}
    assert rec.node_name == "n1" and not rec.ready and rec.deletion_timestamp


def test_node_from_dict_reads_zone_and_readiness() -> None:
    n = node_from_dict(
        {
            "metadata": {"name": "n1", "labels": {"topology.kubernetes.io/zone": "eu-a"}},
            "status": {"conditions": [{"type": "Ready", "status": "True"}]},
        }
    )
    assert n == NodeRecord("n1", "eu-a", True)


# zones


async def test_zone_comes_from_node_label_and_is_cached_per_node(k8s_env: None) -> None:
    src = FakeSource([pod("a", node="n1"), pod("b", node="n1"), pod("c", node="n2")])
    src.nodes["n1"] = NodeRecord("n1", "eu-a", True)
    src.nodes["n2"] = NodeRecord("n2", "eu-b", True)
    d, clock = make(src)
    snap = await next_snapshot(d.watch(), clock)
    assert {p.member_id: p.zone for p in snap} == {"a": "eu-a", "b": "eu-a", "c": "eu-b"}
    assert src.node_reads == 2


async def test_forbidden_nodes_degrade_to_no_zones_with_one_info_line(
    k8s_env: None, caplog: pytest.LogCaptureFixture
) -> None:
    src = FakeSource([pod("a", node="n1"), pod("b", node="n2")])
    src.nodes_forbidden = True
    d, clock = make(src)
    with caplog.at_level("INFO"):
        snap = await next_snapshot(d.watch(), clock)
    assert [p.zone for p in snap] == [None, None]
    assert src.node_reads == 1  # not retried for the second pod
    denials = [r for r in caplog.records if "403" in r.message]
    assert [r.levelname for r in denials] == ["INFO"]  # optional, so not a warning


# watch


async def test_full_snapshot_after_every_change(k8s_env: None) -> None:
    src = FakeSource([pod("a", ip="10.0.0.1")])
    d, clock = make(src)
    it = d.watch()
    assert [p.member_id for p in (await next_snapshot(it, clock))] == ["a"]

    src.script.put_nowait(PodEvent("ADDED", pod("b", ip="10.0.0.2"), "2"))
    assert [p.member_id for p in (await next_snapshot(it, clock))] == ["a", "b"]

    src.script.put_nowait(PodEvent("MODIFIED", pod("b", ip="10.0.0.2", deleting=True)))
    snap = await next_snapshot(it, clock)
    assert [(p.member_id, p.leaving) for p in snap] == [("a", False), ("b", True)]

    src.script.put_nowait(PodEvent("DELETED", pod("a", ip="10.0.0.1")))
    assert [p.member_id for p in (await next_snapshot(it, clock))] == ["b"]
    assert src.watch_rvs == ["1"]


async def test_410_gone_relists_and_continues(k8s_env: None) -> None:
    src = FakeSource([pod("a", ip="10.0.0.1")])
    d, clock = make(src)
    it = d.watch()
    await next_snapshot(it, clock)

    # While the watch was down, a pod appeared that no event told us about.
    src.pods["b"] = pod("b", ip="10.0.0.2")
    src.rv = 50
    src.script.put_nowait(ResourceExpired("too old"))
    snap = await next_snapshot(it, clock)  # no clock advance: 410 re-lists at once

    assert [p.member_id for p in snap] == ["a", "b"]
    assert src.list_calls == 2
    src.script.put_nowait(PodEvent("ADDED", pod("c", ip="10.0.0.3"), "51"))
    assert [p.member_id for p in (await next_snapshot(it, clock))] == ["a", "b", "c"]
    assert src.watch_rvs == ["1", "50"]


async def test_transient_error_backs_off_on_the_clock_then_recovers(k8s_env: None) -> None:
    src = FakeSource([pod("a", ip="10.0.0.1")])
    src.list_errors = [ConnectionError("boom"), ConnectionError("boom again")]
    d, clock = make(src)
    task = asyncio.ensure_future(anext(d.watch()))
    await clock.settle()
    assert not task.done() and src.list_calls == 1  # sleeping on the fake clock

    await clock.advance(seconds=0.4)  # first delay is in [0.5s, 1s]
    assert src.list_calls == 1
    await clock.advance(seconds=0.6)
    assert src.list_calls == 2 and not task.done()  # failed again: longer delay, [1s, 2s]
    await clock.advance(seconds=2)
    assert task.done()
    assert [p.member_id for p in task.result()] == ["a"]
    assert src.list_calls == 3


async def test_list_forbidden_logs_the_missing_permission_and_keeps_retrying(
    k8s_env: None, caplog: pytest.LogCaptureFixture
) -> None:
    src = FakeSource([pod("a", ip="10.0.0.1")])
    src.list_errors = [Forbidden("pods is forbidden")]
    d, clock = make(src)
    task = asyncio.ensure_future(anext(d.watch()))
    with caplog.at_level("ERROR"):
        await clock.settle()
    assert any("'list' and 'watch' on pods" in r.message for r in caplog.records)
    assert not task.done()  # retrying, not ended
    await clock.advance(seconds=1)
    assert task.done() and [p.member_id for p in task.result()] == ["a"]


async def test_watch_error_mid_stream_relists_and_the_iterator_never_ends(k8s_env: None) -> None:
    src = FakeSource([pod("a", ip="10.0.0.1")])
    d, clock = make(src)
    it = d.watch()
    await next_snapshot(it, clock)

    src.pods["b"] = pod("b", ip="10.0.0.2")
    src.script.put_nowait(RuntimeError("connection reset"))
    task = asyncio.ensure_future(anext(it))
    await clock.settle()
    assert not task.done()
    await clock.advance(seconds=1)
    assert [p.member_id for p in task.result()] == ["a", "b"]


async def test_unchanged_state_is_not_re_emitted(k8s_env: None) -> None:
    src = FakeSource([pod("a", ip="10.0.0.1")])
    d, clock = make(src)
    it = d.watch()
    await next_snapshot(it, clock)
    src.script.put_nowait(PodEvent("MODIFIED", pod("a", ip="10.0.0.1", ready=False)))
    task = asyncio.ensure_future(anext(it))
    await clock.settle()
    assert not task.done()  # readiness doesn't change the peer view
    task.cancel()


# Node readiness


async def test_pods_on_a_node_that_is_not_ready_are_reported(k8s_env: None) -> None:
    src = FakeSource([pod("a", node="n1"), pod("b", node="n2"), pod("c", node="n2")])
    src.nodes["n1"] = NodeRecord("n1", None, True)
    src.nodes["n2"] = NodeRecord("n2", None, False)
    d, clock = make(src)
    await next_snapshot(d.watch(), clock)
    reported: list[str] = []
    task = asyncio.ensure_future(d.watch_nodes(reported.append))
    await clock.advance(seconds=9)
    assert reported == []
    await clock.advance(seconds=1)
    assert sorted(reported) == ["b", "c"]
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


async def test_node_checks_pause_when_forbidden_and_resume_once_granted(
    k8s_env: None, caplog: pytest.LogCaptureFixture
) -> None:
    src = FakeSource([pod("a", node="n1")])
    src.nodes["n1"] = NodeRecord(name="n1", zone="z1", ready=False)
    d, clock = make(src)
    await next_snapshot(d.watch(), clock)
    src.nodes_forbidden = True
    not_ready: list[str] = []
    task = asyncio.ensure_future(d.watch_nodes(not_ready.append))
    with caplog.at_level("INFO"):
        await clock.advance(seconds=10)
        reads = src.node_reads
        await clock.advance(minutes=5)
        assert src.node_reads == reads  # not asked again for a while
        src.nodes_forbidden = False  # the RBAC is granted, no restart
        await clock.advance(minutes=6)
    assert not_ready and set(not_ready) == {"a"}  # checked again every poll once allowed
    assert any("allowed to read nodes now" in r.message for r in caplog.records)
    assert not task.done()
    task.cancel()
