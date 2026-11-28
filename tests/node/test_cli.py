"""The ``deferd`` command line."""

import io
import json
import socket
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from deferd.cli import build_parser, inspect_endpoint, load_target, main
from deferd.errors import ConfigurationError
from deferd.stores.base import Safety, StoreGuarantees
from deferd.stores.memory import MemoryStore


def test_parser() -> None:
    parser = build_parser()
    args = parser.parse_args(["run", "myapp.jobs:scheduler"])
    assert (args.command, args.target) == ("run", "myapp.jobs:scheduler")
    args = parser.parse_args(["inspect", "job", "abc", "--admin", "http://h:1"])
    assert (args.what, args.job_id, args.admin) == ("job", "abc", "http://h:1")
    with pytest.raises(SystemExit):
        parser.parse_args(["inspect", "everything"])
    with pytest.raises(SystemExit):
        parser.parse_args([])


def test_migrate_runs_the_store_migration(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["migrate", "--store", "memory://"]) == 0
    assert "migrated" in capsys.readouterr().out


def test_check_prints_health_and_guarantees(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["check", "--store", "memory://"]) == 0
    out = capsys.readouterr().out
    assert "health: ok" in out
    assert "safety: safe" in out
    assert "survives a store crash: no" in out


def test_check_fails_for_an_unsafe_store(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    unsafe = StoreGuarantees(survives_store_crash=False, safety=Safety.UNSAFE, notes=("lossy",))
    monkeypatch.setattr(MemoryStore, "guarantees", lambda self: unsafe)
    assert main(["check", "--store", "memory://"]) == 1
    assert "note: lossy" in capsys.readouterr().out


def test_store_commands_report_an_unknown_store(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["migrate", "--store", "nosuchdb://x"]) == 2
    assert "unknown store" in capsys.readouterr().err


def test_inspect_job_needs_an_id() -> None:
    with pytest.raises(SystemExit):
        main(["inspect", "job"])


def test_inspect_unreachable(capsys: pytest.CaptureFixture[str]) -> None:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    assert main(["inspect", "members", "--admin", f"http://127.0.0.1:{port}"]) == 1
    assert "cannot reach" in capsys.readouterr().err


class _Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        if self.path == "/debug/members":
            body, status = json.dumps({"members": [{"member_id": "a"}]}).encode(), 200
        else:
            body, status = b"no such job\n", 404
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:
        pass


@pytest.fixture
def admin_url() -> Iterator[str]:
    server = HTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()
    server.server_close()


def test_inspect_prints_json(admin_url: str, capsys: pytest.CaptureFixture[str]) -> None:
    out = io.StringIO()
    assert inspect_endpoint(admin_url, "/debug/members", out) == 0
    assert json.loads(out.getvalue()) == {"members": [{"member_id": "a"}]}
    assert main(["inspect", "job", "123", "--admin", admin_url]) == 1
    assert "HTTP 404" in capsys.readouterr().err


def test_load_target() -> None:
    assert load_target("json:dumps") is json.dumps
    assert load_target("os.path:join.__name__") == "join"
    for bad in ("json", "no_such_module_xyz:x", "json:nope"):
        with pytest.raises(ConfigurationError):
            load_target(bad)


def test_run_rejects_a_bad_target(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["run", "json:dumps"]) == 2
    assert "not a deferd.Scheduler" in capsys.readouterr().err
    assert main(["run", "no_such_module_xyz:scheduler"]) == 2
