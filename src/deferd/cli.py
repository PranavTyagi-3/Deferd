"""The command line.

deferd run app.module:scheduler       the dedicated scheduler process; runs until
                                      SIGTERM/SIGINT, then leaves gracefully
deferd inspect members                a running pod's view of the cluster
deferd inspect job <id>               where a job is and what state it's in
deferd migrate --store URL            create or update the store's schema
deferd check --store URL              the store's health and guarantees; exit 1 if not good
"""

import argparse
import asyncio
import importlib
import json
import os
import sys
import urllib.error
import urllib.request
from typing import Any, TextIO

from deferd.errors import ConfigurationError
from deferd.stores.base import Safety
from deferd.stores.registry import resolve_store

DEFAULT_ADMIN_URL = "http://127.0.0.1:9090"
ENV_ADMIN_URL = "DEFERD_ADMIN_URL"
_HTTP_TIMEOUT = 5.0

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_USAGE = 2


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="deferd", description="Delayed jobs, no broker.")
    sub = parser.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", help="run a dedicated scheduler process")
    run.add_argument("target", help="module:attribute, e.g. myapp.jobs:scheduler")

    migrate = sub.add_parser("migrate", help="create or update the store's schema")
    migrate.add_argument("--store", required=True)

    check = sub.add_parser("check", help="report the store's health and guarantees")
    check.add_argument("--store", required=True)

    inspect = sub.add_parser("inspect", help="inspect a running member")
    inspect.add_argument("what", choices=["members", "job"])
    inspect.add_argument("job_id", nargs="?")
    inspect.add_argument(
        "--admin",
        default=None,
        help=f"admin endpoint base URL (default: ${ENV_ADMIN_URL} or {DEFAULT_ADMIN_URL})",
    )

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    command: str = args.command
    if command == "run":
        return _run(args.target)
    if command == "inspect":
        if args.what == "job" and not args.job_id:
            parser.error("inspect job needs a job id")
        base = args.admin or os.environ.get(ENV_ADMIN_URL) or DEFAULT_ADMIN_URL
        path = "/debug/members" if args.what == "members" else f"/debug/jobs/{args.job_id}"
        return inspect_endpoint(base, path)
    work = migrate_store if command == "migrate" else check_store
    try:
        return asyncio.run(work(args.store))
    except ConfigurationError as e:
        print(f"deferd {command}: {e}", file=sys.stderr)
        return EXIT_USAGE
    except Exception as e:
        print(f"deferd {command}: {type(e).__name__}: {e}", file=sys.stderr)
        return EXIT_ERROR


# deferd migrate, deferd check


async def migrate_store(url: str) -> int:
    store = resolve_store(url)
    # no connect() first: a store may refuse to connect until it is migrated
    await store.migrate()
    print(f"migrated the {url.split('://', 1)[0]} store")
    return EXIT_OK


async def check_store(url: str) -> int:
    store = resolve_store(url)
    await store.connect()
    try:
        health = await store.health()
    finally:
        await store.close()
    guarantees = store.guarantees()
    print(f"health: {'ok' if health.ok else 'DOWN'} {health.detail}".rstrip())
    print(f"safety: {guarantees.safety}")
    print(f"survives a store crash: {'yes' if guarantees.survives_store_crash else 'no'}")
    for note in guarantees.notes:
        print(f"note: {note}")
    return EXIT_OK if health.ok and guarantees.safety is not Safety.UNSAFE else EXIT_ERROR


# deferd run


def load_target(target: str) -> Any:
    """Import "module:attribute" (dotted attributes allowed). The working directory is on the
    import path, as with `python -m`."""
    module_name, sep, attr = target.partition(":")
    if not sep or not module_name or not attr:
        raise ConfigurationError(f"target must look like module:attribute, got {target!r}")
    cwd = os.getcwd()
    if cwd not in sys.path:
        sys.path.insert(0, cwd)
    try:
        obj: Any = importlib.import_module(module_name)
    except ImportError as e:
        raise ConfigurationError(f"cannot import {module_name!r}: {e}") from e
    for part in attr.split("."):
        try:
            obj = getattr(obj, part)
        except AttributeError as e:
            raise ConfigurationError(f"{module_name!r} has no attribute {attr!r}") from e
    return obj


def _run(target: str) -> int:
    from deferd.log import configure_logging
    from deferd.scheduler import Scheduler

    try:
        scheduler = load_target(target)
        if not isinstance(scheduler, Scheduler):
            raise ConfigurationError(
                f"{target} is a {type(scheduler).__name__}, not a deferd.Scheduler"
            )
        settings = scheduler.settings
        configure_logging(settings.log_level.upper(), as_json=settings.log_json)
        asyncio.run(scheduler.serve())
    except ConfigurationError as e:
        print(f"deferd run: configuration error: {e}", file=sys.stderr)
        return EXIT_USAGE
    except KeyboardInterrupt:
        return EXIT_OK
    return EXIT_OK


# deferd inspect


def inspect_endpoint(base: str, path: str, out: TextIO | None = None) -> int:
    """GET base + path and print the JSON body, indented."""
    stream = out if out is not None else sys.stdout
    url = base.rstrip("/") + path
    try:
        with urllib.request.urlopen(url, timeout=_HTTP_TIMEOUT) as response:
            body = response.read()
    except urllib.error.HTTPError as e:
        detail = e.read().decode(errors="replace").strip()
        print(f"deferd inspect: {url}: HTTP {e.code} {detail}", file=sys.stderr)
        return EXIT_ERROR
    except (urllib.error.URLError, OSError) as e:
        print(f"deferd inspect: cannot reach {url}: {e}", file=sys.stderr)
        return EXIT_ERROR
    try:
        parsed = json.loads(body)
    except ValueError:
        stream.write(body.decode(errors="replace"))
        return EXIT_OK
    stream.write(json.dumps(parsed, indent=2, sort_keys=True) + "\n")
    return EXIT_OK
