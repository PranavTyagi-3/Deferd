from collections.abc import AsyncIterator, Iterator

import pytest
from redis.asyncio import Redis

from deferd.errors import ConfigurationError
from deferd.jobs.durability import Durability
from deferd.stores.base import Safety
from deferd.stores.redis.store import RedisStore
from deferd.testing.conformance.store import StoreConformance, make_job
from deferd.testing.sim import SimCluster
from deferd.testing.sim.harness import HandlerOptions

containers = pytest.importorskip("testcontainers.core.container")
strategies = pytest.importorskip("testcontainers.core.wait_strategies")


def start_redis(*args: str) -> Iterator[str]:
    """Run a Redis container with the given server arguments and yield its URL."""
    container = containers.DockerContainer("redis:7").with_command(f"redis-server {' '.join(args)}")
    container.with_exposed_ports(6379)
    container.waiting_for(strategies.LogMessageWaitStrategy("Ready to accept connections"))
    try:
        container.start()
    except Exception as e:
        pytest.skip(f"Docker isn't available: {e}")
    try:
        host = container.get_container_host_ip()
        port = container.get_exposed_port(6379)
        yield f"redis://{host}:{port}/0"
    finally:
        container.stop()


@pytest.fixture(scope="module")
def redis_url() -> Iterator[str]:
    yield from start_redis("--appendonly yes --appendfsync always")


@pytest.fixture(scope="module")
def plain_redis_url() -> Iterator[str]:
    yield from start_redis("--appendonly no")


class TestRedisStore(StoreConformance):
    @pytest.fixture
    async def store(self, redis_url: str) -> AsyncIterator[RedisStore]:
        store = RedisStore.from_url(redis_url)
        await store.connect()
        await store._redis().flushdb()
        await store.migrate()
        yield store
        await store.close()

    async def test_aof_always_is_safe(self, store: RedisStore) -> None:
        assert store.guarantees().safety == Safety.SAFE
        assert store.guarantees().survives_store_crash

    async def test_aof_everysec_is_weak(self, store: RedisStore, redis_url: str) -> None:
        client = Redis.from_url(redis_url)
        await client.config_set("appendfsync", "everysec")
        try:
            other = RedisStore.from_url(redis_url)
            await other.connect()
            assert other.guarantees().safety == Safety.WEAK
            await other.close()
        finally:
            await client.config_set("appendfsync", "always")
            await client.aclose()

    async def test_app_names_are_separate(self, store: RedisStore, redis_url: str) -> None:
        other = RedisStore.from_url(redis_url + "?app_name=other")
        await other.connect()
        await store.insert(make_job(1))
        assert await other.get(make_job(1).id) is None
        await other.close()

    async def test_big_numbers_and_nested_payload_round_trip(self, store: RedisStore) -> None:
        job = make_job(1)
        job.payload = {"big": 2**70, "nested": {"a": [1, {"b": None}], "t": True}, "f": 1.5}
        await store.insert(job)
        assert await store.get(job.id) == job


async def test_without_aof_is_unsafe(plain_redis_url: str) -> None:
    store = RedisStore.from_url(plain_redis_url)
    await store.connect()
    try:
        assert store.guarantees().safety == Safety.UNSAFE
        assert not store.guarantees().survives_store_crash
    finally:
        await store.close()


async def test_a_node_refuses_to_start_on_redis_without_aof(plain_redis_url: str) -> None:
    cluster = SimCluster(
        1, handlers=(HandlerOptions("p", durability=Durability.PERSISTED),), store=plain_redis_url
    )
    try:
        with pytest.raises(ConfigurationError, match="allow_unsafe_store"):
            await cluster.start()
    finally:
        await cluster.close()


def test_from_url_reads_the_app_name() -> None:
    store = RedisStore.from_url("redis://h:1/0?app_name=prod")
    assert store._app_name == "prod"
    assert "app_name" not in store._url
    assert RedisStore.from_url("redis://h:1/0")._app_name == "default"
