import time
from collections.abc import AsyncIterator, Iterator

import pytest
from docker import from_env
from pymongo import AsyncMongoClient, MongoClient
from pymongo.errors import PyMongoError
from testcontainers.core.container import DockerContainer

from deferd.stores.base import Safety
from deferd.stores.mongo.store import MongoStore
from deferd.testing.conformance.store import StoreConformance

PORT = 27017


def _docker_reachable() -> bool:
    try:
        from_env().ping()
    except Exception:
        return False
    return True


def _wait_until_ready(url: str) -> None:
    for _ in range(120):
        try:
            with MongoClient(url, serverSelectionTimeoutMS=1000) as client:
                client.admin.command("ping")
            return
        except PyMongoError:
            time.sleep(0.5)
    raise RuntimeError(f"mongo at {url} did not come up")


@pytest.fixture(scope="module")
def mongo_url() -> Iterator[str]:
    if not _docker_reachable():
        pytest.skip("Docker is not reachable")
    with DockerContainer("mongo:7").with_exposed_ports(PORT) as container:
        host = container.get_container_host_ip()
        port = container.get_exposed_port(PORT)
        url = f"mongodb://{host}:{port}/deferd"
        _wait_until_ready(url)
        yield url


class TestMongoStore(StoreConformance):
    @pytest.fixture
    async def store(self, mongo_url: str) -> AsyncIterator[MongoStore]:
        # Empty the collection first; the store itself is connected and migrated after.
        async with AsyncMongoClient(mongo_url) as client:
            await client["deferd"]["deferd_jobs"].delete_many({})
            await client["deferd"]["deferd_apps"].delete_many({})
        store = MongoStore.from_url(mongo_url)
        await store.connect()
        await store.migrate()
        yield store
        await store.close()

    async def test_guarantees_on_standalone_are_weak(self, store: MongoStore) -> None:
        guarantees = store.guarantees()
        assert guarantees.safety is Safety.WEAK
        assert "standalone: no replica set" in guarantees.notes
