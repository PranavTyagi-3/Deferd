import time
from collections.abc import AsyncIterator, Iterator

import pytest
from docker import from_env
from elasticsearch import AsyncElasticsearch, Elasticsearch
from testcontainers.core.container import DockerContainer

from deferd.stores.base import Safety
from deferd.stores.elasticsearch.store import ElasticsearchStore
from deferd.testing.conformance.store import StoreConformance

PORT = 9200
IMAGE = "docker.elastic.co/elasticsearch/elasticsearch:8.15.0"


def _docker_reachable() -> bool:
    try:
        from_env().ping()
    except Exception:
        return False
    return True


def _wait_until_ready(url: str) -> None:
    for _ in range(240):
        try:
            with Elasticsearch(url, request_timeout=2) as client:
                # Answering GET / is not enough: wait until startup tasks are done.
                health = client.cluster.health(wait_for_status="yellow", timeout="5s")
                if not health["timed_out"] and health["number_of_pending_tasks"] == 0:
                    return
        except Exception:
            pass
        time.sleep(0.5)
    raise RuntimeError(f"elasticsearch at {url} did not come up")


@pytest.fixture(scope="module")
def es_address() -> Iterator[str]:
    if not _docker_reachable():
        pytest.skip("Docker is not reachable")
    container = (
        DockerContainer(IMAGE)
        .with_env("discovery.type", "single-node")
        .with_env("xpack.security.enabled", "false")
        .with_env("ES_JAVA_OPTS", "-Xms512m -Xmx512m")
        .with_exposed_ports(PORT)
    )
    with container:
        address = f"{container.get_container_host_ip()}:{container.get_exposed_port(PORT)}"
        _wait_until_ready(f"http://{address}")
        yield address


class TestElasticsearchStore(StoreConformance):
    @pytest.fixture
    async def store(self, es_address: str) -> AsyncIterator[ElasticsearchStore]:
        # Drop the indices first; the store itself is connected and migrated after.
        async with AsyncElasticsearch(f"http://{es_address}") as client:
            await client.indices.delete(index="deferd_jobs,deferd_apps", ignore_unavailable=True)
        store = ElasticsearchStore.from_url(f"elasticsearch://{es_address}")
        await store.connect()
        await store.migrate()
        yield store
        await store.close()

    async def test_migrate_works_before_connect(self, es_address: str) -> None:
        async with AsyncElasticsearch(f"http://{es_address}") as client:
            await client.indices.delete(index="deferd_jobs,deferd_apps", ignore_unavailable=True)
            fresh = ElasticsearchStore.from_url(f"elasticsearch://{es_address}")
            await fresh.migrate()
            assert await client.indices.exists(index="deferd_jobs")
            assert await client.indices.exists(index="deferd_apps")

    async def test_guarantees_on_single_node_are_weak(self, store: ElasticsearchStore) -> None:
        guarantees = store.guarantees()
        assert guarantees.safety is Safety.WEAK
        assert "single node: no replicas" in guarantees.notes
