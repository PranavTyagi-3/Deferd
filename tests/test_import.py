import importlib


def test_import_works_without_extras() -> None:
    deferd = importlib.import_module("deferd")
    assert deferd.Scheduler is not None
