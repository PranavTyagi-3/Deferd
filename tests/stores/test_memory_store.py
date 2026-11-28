from collections.abc import AsyncIterator

import pytest

from deferd.stores.memory import MemoryStore
from deferd.testing.conformance.store import StoreConformance


class TestMemoryStore(StoreConformance):
    @pytest.fixture
    async def store(self) -> AsyncIterator[MemoryStore]:
        store = MemoryStore.from_url("memory://")
        await store.connect()
        await store.migrate()
        yield store
        await store.close()
