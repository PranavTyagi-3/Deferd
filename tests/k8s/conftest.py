"""Kubernetes e2e fixtures. The whole directory is skipped unless the suite can really run.

Enabled when DEFERD_E2E=1 and docker (running), kind and kubectl are available. In CI
(the CI environment variable is set) a missing tool is an error rather than a skip, so a broken
runner cannot make the job pass by running nothing.

DEFERD_E2E_KEEP=1 leaves the kind cluster up afterwards for debugging.
DEFERD_E2E_ARTIFACTS=<dir> is where failure diagnostics go (default: build/e2e-artifacts).
"""

import os
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))  # tests run with --import-mode=importlib: no sibling imports

import k8s_helpers as k  # noqa: E402

FIRST_TEST_TIMEOUT = 1800  # the session fixture (image build, cluster, rollout) runs inside it


def _unavailable_reason() -> str | None:
    if os.environ.get("DEFERD_E2E") != "1":
        return "Kubernetes e2e suite: set DEFERD_E2E=1 to run it (needs docker, kind, kubectl)"
    missing = k.missing_tools()
    if missing:
        return f"Kubernetes e2e suite: not found on PATH: {', '.join(missing)}"
    if not k.docker_running():
        return "Kubernetes e2e suite: the docker daemon is not running"
    return None


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    mine = [item for item in items if HERE in item.path.parents]
    if not mine:
        return
    reason = _unavailable_reason()
    if reason is not None and not (os.environ.get("CI") and os.environ.get("DEFERD_E2E") == "1"):
        skip = pytest.mark.skip(reason=reason)
        for item in mine:
            item.add_marker(skip)
        return
    # pytest-timeout counts fixture setup against the first test that needs the fixture.
    mine[0].add_marker(pytest.mark.timeout(FIRST_TEST_TIMEOUT), append=False)


@pytest.fixture(scope="session")
def cluster(request: pytest.FixtureRequest) -> Iterator[None]:
    reason = _unavailable_reason()
    if reason is not None:
        pytest.fail(reason)  # only reachable in CI; elsewhere the tests were skipped
    logs: k.LogCollector | None = None
    try:
        k.bring_up()
        logs = k.LogCollector(
            Path(os.environ.get("DEFERD_E2E_LOGS", k.REPO / "build" / "e2e-logs"))
        )
        logs.start()
        yield
    finally:
        if logs is not None:
            logs.stop()
        failed = request.session.testsfailed > 0
        if failed or os.environ.get("DEFERD_E2E_ARTIFACTS"):
            out = Path(os.environ.get("DEFERD_E2E_ARTIFACTS", k.REPO / "build" / "e2e-artifacts"))
            k.collect_diagnostics(out)
        if os.environ.get("DEFERD_E2E_KEEP") != "1":
            k.tear_down()


@pytest.fixture
def healthy(cluster: None) -> None:
    """Start every test from a settled cluster: all pods ready, none terminating."""
    k.wait_for_healthy(timeout=240)
