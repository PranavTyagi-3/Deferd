import asyncio
from collections.abc import AsyncIterator, Iterator

import pytest

from deferd.cli import migrate_store
from deferd.errors import ConfigurationError
from deferd.stores.base import Safety
from deferd.stores.mysql.store import MySQLStore
from deferd.testing.conformance.store import StoreConformance

pytest.importorskip("aiomysql")
pytest.importorskip("testcontainers")

from testcontainers.core.container import DockerContainer

PASSWORD = "deferd"
DATABASE = "deferd"


@pytest.fixture(scope="module")
def mysql_url() -> Iterator[str]:
    container = (
        DockerContainer("mysql:8.0")
        .with_env("MYSQL_ROOT_PASSWORD", PASSWORD)
        .with_env("MYSQL_DATABASE", DATABASE)
        .with_command("--default-authentication-plugin=mysql_native_password")
        .with_exposed_ports(3306)
    )
    try:
        container.start()
    except Exception as e:
        pytest.skip(f"Docker is not available: {e}")
    try:
        host = container.get_container_host_ip()
        port = container.get_exposed_port(3306)
        yield f"mysql://root:{PASSWORD}@{host}:{port}/{DATABASE}?app_name=test"
    finally:
        container.stop()


async def wait_until_ready(url: str) -> None:
    # the image restarts the server once while it starts, so retry until it accepts us
    for attempt in range(60):
        try:
            await MySQLStore.from_url(url).migrate()
            return
        except Exception:
            if attempt == 59:
                raise
            await asyncio.sleep(1)  # noqa: TID251


@pytest.fixture(scope="module")
def migrated_url(mysql_url: str) -> str:
    asyncio.run(wait_until_ready(mysql_url))
    return mysql_url


@pytest.fixture
async def store(migrated_url: str) -> AsyncIterator[MySQLStore]:
    store = MySQLStore.from_url(migrated_url)
    await store.connect()
    await store._execute("TRUNCATE TABLE deferd_jobs")
    await store._execute("TRUNCATE TABLE deferd_apps")
    yield store
    await store.close()


class TestMySQLStore(StoreConformance):
    async def test_connect_without_migrate_raises(self, migrated_url: str) -> None:
        missing = MySQLStore.from_url(migrated_url + "&table=deferd_not_migrated")
        with pytest.raises(ConfigurationError, match="deferd migrate"):
            await missing.connect()

    async def test_cli_migrate_on_a_fresh_table(self, migrated_url: str) -> None:
        url = migrated_url + "&table=deferd_cli_fresh"
        assert await migrate_store(url) == 0
        fresh = MySQLStore.from_url(url)
        await fresh.connect()
        await fresh.close()

    async def test_migrate_twice_is_fine(self, migrated_url: str) -> None:
        other = MySQLStore.from_url(migrated_url + "&table=deferd_twice")
        await other.migrate()
        await other.migrate()
        await other.connect()
        await other.close()

    async def test_guarantees_are_safe_by_default(self, store: MySQLStore) -> None:
        guarantees = store.guarantees()
        assert guarantees.safety == Safety.SAFE
        assert guarantees.survives_store_crash

    async def test_guarantees_before_connect_are_weak(self) -> None:
        store = MySQLStore.from_url("mysql://u:p@localhost:3306/db")
        assert store.guarantees().safety == Safety.WEAK
