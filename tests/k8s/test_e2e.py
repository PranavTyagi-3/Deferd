"""End-to-end checks on a real kind cluster (1 control plane, 3 workers).

How runs are counted: the test handler POSTs every run to a sink pod that the tests never
delete (deploy/kind/e2eapp/sink.py). Counting log lines would lose the runs of any pod we delete,
because a deleted pod's logs go with it (`kubectl logs --previous` only covers restarted
containers). The sink also survives rolling restarts. Jobs are scheduled with
`kubectl exec ... python -m e2eapp.schedule`, which prints an id only after `schedule()` has
returned, so every id the tests hold was acknowledged by a scheduler.

Assumed admin JSON shapes (the runtime is being finished in parallel; adjust `_member_nodes` and
`_placement` if they differ):
  /debug/members       {"members": [{...one entry per member, including a node name...}]}
  /debug/jobs/<id>     {"owner": <member>, "backups": [<member>, ...], ...}
where <member> is a string or an object carrying the pod name or member id.
"""

import json
import os
import random
from typing import Any, cast

import k8s_helpers as k
import pytest

pytestmark = pytest.mark.usefixtures("healthy")

NODE_KEYS = ("node", "node_name", "nodeName")


# ------------------------------------------------------------------ parsing /debug/*


def _strings(value: Any) -> list[str]:
    found: list[str] = []
    if isinstance(value, str):
        found.append(value)
    elif isinstance(value, dict):
        for item in cast("dict[str, Any]", value).values():
            found.extend(_strings(item))
    elif isinstance(value, list):
        for item in cast("list[Any]", value):
            found.extend(_strings(item))
    return found


def _member_entries(doc: Any) -> list[dict[str, Any]]:
    entries: Any = doc
    if isinstance(doc, dict):
        top = cast("dict[str, Any]", doc)
        entries = top.get("members", top.get("peers"))
    if isinstance(entries, dict):
        entries = list(cast("dict[str, Any]", entries).values())
    if not isinstance(entries, list):
        raise AssertionError("unrecognised /debug/members shape")
    result: list[dict[str, Any]] = []
    for entry in cast("list[Any]", entries):
        if not isinstance(entry, dict):
            raise AssertionError("unrecognised /debug/members entry")
        result.append(cast("dict[str, Any]", entry))
    return result


def _member_nodes(doc: Any) -> dict[str, str]:
    """Every string a member entry carries (pod name, id, address...) -> its node name."""
    aliases: dict[str, str] = {}
    for entry in _member_entries(doc):
        node = next((str(entry[key]) for key in NODE_KEYS if entry.get(key)), None)
        if node is None:
            raise AssertionError(f"member entry has no node name: {entry}")
        for text in _strings(entry):
            aliases[text] = node
    return aliases


def _resolve_node(member: Any, aliases: dict[str, str]) -> str:
    for text in _strings(member):
        if text in aliases:
            return aliases[text]
    raise AssertionError(f"cannot map {member!r} to a node (known: {sorted(aliases)[:20]})")


def _placement(job_doc: Any, aliases: dict[str, str]) -> tuple[str, list[str]]:
    fields = cast("dict[str, Any]", job_doc)
    owner = fields.get("owner")
    backups: Any = fields.get("backups", fields.get("backup"))
    if owner is None or backups is None:
        raise AssertionError(f"/debug/jobs/<id> has no owner/backups: {str(job_doc)[:500]}")
    members: list[Any] = cast("list[Any]", backups) if isinstance(backups, list) else [backups]
    return _resolve_node(owner, aliases), [_resolve_node(b, aliases) for b in members]


# ------------------------------------------------------------------ scenarios


@pytest.mark.timeout(300)
def test_new_pods_become_ready() -> None:
    """The rollout completed (no membership deadlock) and every member sees the whole cluster."""
    pods = k.list_pods()
    assert len(pods) == k.REPLICAS
    assert all(p.ready for p in pods)
    for pod in pods:
        for path in ("/healthz", "/readyz"):
            status, body = k.admin_get(pod.name, path)
            assert status == 200, f"{pod.name} {path}: {status} {body[:200]}"
        members = _member_entries(k.admin_json(pod.name, "/debug/members"))
        assert len(members) >= k.REPLICAS, f"{pod.name} sees only {len(members)} members"


@pytest.mark.timeout(300)
def test_pods_spread_over_nodes() -> None:
    pods = k.list_pods()
    nodes = {p.node for p in pods}
    # Spreading is soft (ScheduleAnyway), so insist on spread, not on perfection.
    assert len(nodes) >= 2, f"all pods on one node: {nodes}"
    print(f"\npods per node: { {n: sum(p.node == n for p in pods) for n in sorted(nodes)} }")
    aliases = _member_nodes(k.admin_json(pods[0].name, "/debug/members"))
    for pod in pods:
        assert aliases.get(pod.name, pod.node) == pod.node, (
            f"{pod.name}: deferd says {aliases.get(pod.name)}, kubernetes says {pod.node}"
        )


@pytest.mark.timeout(600)
def test_backups_land_on_a_different_node_from_their_owner() -> None:
    pods = k.usable_pods()
    assert len({p.node for p in pods}) >= 2, "needs pods on at least two nodes"
    ids = k.schedule_batch(pods[0].name, batch="placement", count=30, delay=300)
    assert len(ids) == 30
    k.pause(5)  # replication to the backup is part of the commit, this only lets the view settle
    aliases = _member_nodes(k.admin_json(pods[0].name, "/debug/members"))
    colocated: list[str] = []
    for job_id in ids:
        doc = None
        for pod in pods:
            status, body = k.admin_get(pod.name, f"/debug/jobs/{job_id}")
            if status == 200:
                doc = json.loads(body)
                break
        assert doc is not None, f"no pod knows job {job_id}"
        owner_node, backup_nodes = _placement(doc, aliases)
        assert backup_nodes, f"job {job_id} has no backup"
        if owner_node in backup_nodes:
            colocated.append(job_id)
    assert not colocated, f"{len(colocated)} of {len(ids)} jobs have a backup on the owner's node"


@pytest.mark.timeout(900)
def test_rolling_deploy_under_load_loses_nothing() -> None:
    loader = k.Loader("roll")
    loader.start()
    try:
        k.pause(15)  # steady load before the deploy
        k.rollout_restart_and_wait(timeout=600)
        k.pause(15)  # and after it
    finally:
        ids = loader.finish()
    k.wait_for_healthy(timeout=120)
    outcome = k.settle_outcome(ids, timeout=180)
    print(f"\nrolling deploy: {outcome.summary()} failed_batches={loader.failed_batches}")
    assert outcome.scheduled > 0, "the loader scheduled nothing"
    assert not outcome.missing, f"lost jobs: {outcome.missing}"
    assert not outcome.duplicates, f"duplicate runs: {outcome.duplicates}"


@pytest.mark.timeout(1200)
def test_deleting_random_pods_under_load_loses_no_replicated_job() -> None:
    rng = random.Random(int(os.environ.get("DEFERD_E2E_SEED", "1")))
    kills = int(os.environ.get("DEFERD_E2E_KILLS", "4"))
    loader = k.Loader("kill")
    loader.start()
    try:
        k.pause(10)
        for i in range(kills):
            victim = rng.choice(k.usable_pods())
            hard = i % 2 == 0  # alternate hard kills and graceful deletes
            args = ["delete", "pod", victim.name, "--wait=false"]
            if hard:
                args += ["--grace-period=0", "--force"]
            print(f"\nkill {i + 1}/{kills}: {victim.name} ({'hard' if hard else 'graceful'})")
            k.kubectl(*args)
            k.pause(2)
            k.wait_for_healthy(timeout=240)
            k.pause(10)  # let replication restore a second copy before the next kill
    finally:
        ids = loader.finish()
    outcome = k.settle_outcome(ids, timeout=180)
    print(f"random deletes: {outcome.summary()} failed_batches={loader.failed_batches}")
    for job, pods in sorted(outcome.duplicates.items()):
        print(f"  duplicate: job {job} ran on {pods}")
    assert outcome.scheduled > 0, "the loader scheduled nothing"
    assert not outcome.missing, f"lost REPLICATED jobs: {outcome.missing}"
