"""Test helpers for deferd users. Importing this doesn't import pytest; the fixtures are in
deferd.testing.pytest_plugin."""

from deferd.testing.fake_clock import FakeClock

__all__ = ["FakeClock"]
