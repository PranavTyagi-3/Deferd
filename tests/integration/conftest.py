"""Integration tests: real processes on localhost."""

import pytest


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line(
        "markers", "integration: spawns real deferd processes on localhost (a few seconds)"
    )
