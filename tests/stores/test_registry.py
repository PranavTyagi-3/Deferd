from importlib.metadata import EntryPoint

import pytest

from deferd.errors import ConfigurationError
from deferd.stores import registry
from deferd.stores.memory import MemoryStore
from deferd.stores.registry import resolve_store


def test_memory_url_gives_a_memory_store() -> None:
    assert isinstance(resolve_store("memory://"), MemoryStore)


def test_a_store_object_is_returned_as_is() -> None:
    store = MemoryStore()
    assert resolve_store(store) is store


def test_unknown_scheme_lists_the_known_ones() -> None:
    with pytest.raises(ConfigurationError, match=r"unknown store 'nope'.*memory.*mysql"):
        resolve_store("nope://host/db")


@pytest.mark.parametrize(
    ("url", "extra"),
    [
        ("mysql://u:p@db/app", "mysql"),
        ("mongodb://db/app", "mongo"),
        ("mongodb+srv://db/app", "mongo"),
        ("redis://cache/0", "redis"),
        ("rediss://cache/0", "redis"),
    ],
)
def test_missing_driver_names_the_extra_to_install(
    url: str, extra: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(self: EntryPoint) -> None:
        raise ImportError("No module named 'driver'")

    monkeypatch.setattr(EntryPoint, "load", fail)
    with pytest.raises(ConfigurationError, match=rf'pip install "deferd\[{extra}\]"'):
        resolve_store(url)


def test_a_url_without_an_app_name_gets_the_schedulers(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[str] = []

    class Recorder:
        @classmethod
        def from_url(cls, url: str) -> "Recorder":
            seen.append(url)
            return cls()

    class FakeEntryPoint:
        name = "fake"

        def load(self) -> type:
            return Recorder

    monkeypatch.setattr(registry, "entry_points", lambda group: [FakeEntryPoint()])
    registry.resolve_store("fake://host/db", "orders")
    registry.resolve_store("fake://host/db?x=1", "orders")
    registry.resolve_store("fake://host/db?app_name=other", "orders")
    assert seen == [
        "fake://host/db?app_name=orders",
        "fake://host/db?x=1&app_name=orders",
        "fake://host/db?app_name=other",
    ]
