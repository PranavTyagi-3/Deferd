"""All settings, in one place.

Values come from, lowest priority first: the defaults below, DEFERD_* environment variables,
then arguments in code (Settings.from_env(**arguments)). Durations in environment variables are
seconds, optionally with a unit: 2.5, 30s, 10m, 12h, 7d (DEFERD_DEAD_AFTER=2.5,
DEFERD_FINISHED_RETENTION=7d). Maps are "a=x,b=y", booleans are true/false.

Static discovery with no peers is a cluster of one: MEMORY jobs work, REPLICATED ones are
refused (there's nowhere to put the copy).
"""

import ipaddress
import logging
import os
from dataclasses import dataclass, field, fields
from datetime import timedelta
from typing import Any

from deferd.errors import ConfigurationError
from deferd.jobs.durability import REPLICATED, Durability, check_supported
from deferd.jobs.retry import Backoff

log = logging.getLogger("deferd.config")

MIB = 1024 * 1024
MIN_RETENTION = timedelta(minutes=10)  # the least a finished job may be kept


def check_retention(name: str, value: timedelta) -> None:
    """Refuse a retention under MIN_RETENTION."""
    if value < MIN_RETENTION:
        raise ConfigurationError(
            f"{name} must be at least 10 minutes, got {value}: "
            "finished jobs stay in the store so that a late write from a pod that lost a job "
            "can't bring it back to life"
        )


@dataclass(slots=True)
class Settings:
    app_name: str
    discovery: Any = "static"  # "static", "kubernetes", or a Discovery object
    store: Any = None  # a store URL such as "mysql://...", or a JobStore object
    default_durability: Durability = REPLICATED
    default_timeout: timedelta = timedelta(minutes=5)
    default_max_attempts: int = 5
    default_retry: Backoff = field(default_factory=Backoff)
    default_expires_after: timedelta | None = None  # None: jobs never expire

    # Who this pod is and where the others are (static discovery)
    self_id: str | None = None
    peers: dict[str, str] = field(default_factory=dict)  # member id -> "host:port"
    nodes: dict[str, str] = field(default_factory=dict)  # member id -> machine name
    bind_host: str | None = None  # None: this pod's own address, never all interfaces
    advertise_host: str | None = None  # the host other pods should connect to, if different
    cluster_port: int = 7946
    label_selector: str | None = None  # Kubernetes; default: this pod's own "app" label

    # Endpoints
    admin_host: str = "0.0.0.0"
    admin_port: int = 9090  # 0 turns the admin server off
    socket: str | None = None  # where web workers reach the scheduler; None: from the app_name

    # The shared secret pods prove they know before talking. None: read it from secret_env.
    secret: bytes | None = None
    secret_env: str = "DEFERD_SECRET"

    # Membership
    join_timeout: timedelta = timedelta(seconds=10)
    heartbeat_interval: timedelta = timedelta(seconds=1)
    suspect_after: timedelta = timedelta(seconds=3)
    dead_after: timedelta = timedelta(seconds=15)

    # Replication
    takeover_delay: timedelta = timedelta(seconds=30)  # how late an owner may be before asking
    no_reply_timeout: timedelta = timedelta(minutes=2)  # a silent but alive owner, then take over
    request_timeout: timedelta = timedelta(seconds=5)
    query_retry: timedelta = timedelta(seconds=10)  # ask a silent owner again after this
    min_grace: timedelta = timedelta(seconds=5)  # never check a brand new copy sooner
    # a backup of rank N waits N times this before taking over
    takeover_stagger: timedelta = timedelta(seconds=10)
    rereplication_rate: float = 200.0  # jobs per second given new backups after a failure
    retry_interval: timedelta = timedelta(seconds=5)  # no pod could take copies: look again after
    max_store_candidates: int = 3  # pods tried as a backup before schedule() gives up
    push_batch: int = 500  # state changes per message (also capped by size)
    handoff_batch: int = 500  # jobs per handoff message (also capped by size)
    push_backoff_base: timedelta = timedelta(milliseconds=200)
    push_backoff_max: timedelta = timedelta(seconds=10)
    tombstone_ttl: timedelta = timedelta(minutes=10)  # how long finished job ids are remembered

    # Store (PERSISTED and DURABLE jobs)
    # Finished jobs stay in the store this long: they stop a late write from bringing a job back.
    finished_retention: timedelta = timedelta(days=7)
    recovery_interval: timedelta = timedelta(seconds=10)  # look for jobs of dead owners
    cleanup_interval: timedelta = timedelta(minutes=10)  # delete finished jobs this often
    store_claim_batch: int = 500  # jobs claimed from the store per call
    allow_unsafe_store: bool = False  # run on a store whose guarantees are UNSAFE
    app_name_takeover: bool = False  # take app_name over from another application
    app_stale_after: timedelta = timedelta(days=30)  # an unused app_name may be taken after this

    # Limits
    max_pending_jobs: int = 200_000
    max_pending_bytes: int = 256 * MIB  # estimated as payload size + job_overhead_bytes per job
    job_overhead_bytes: int = 512
    max_payload_bytes: int = 1 * MIB  # every copy travels between pods: keep payloads small
    max_concurrency: int = 100
    max_backup_copies: int = 400_000  # copies held for other pods; STOREs beyond it are refused
    # Bytes of copies held for other pods (payload + backup_overhead_bytes each); STOREs beyond
    # it are refused. None: 40% of the container memory limit, or 512 MiB without a limit.
    max_backup_bytes: int | None = None
    backup_overhead_bytes: int = 5120  # measured: a copy takes about 5 KB besides its payload
    # Above this share of the container memory limit, STOREs are refused and schedule() warns.
    memory_high_water: float = 0.8
    catch_up_rate: float = 100.0  # overdue jobs started per second after a takeover
    catch_up_burst: int = 100

    # Process
    shutdown_grace: timedelta = timedelta(seconds=30)  # keep below terminationGracePeriodSeconds
    watchdog: bool = True
    liveness_stall: timedelta = timedelta(seconds=60)  # /healthz fails only for a stuck loop
    log_level: str = "INFO"
    log_json: bool = False

    def __post_init__(self) -> None:
        self.default_durability = Durability.parse(self.default_durability)
        if isinstance(self.secret, str):
            self.secret = self.secret.encode()

    @property
    def has_store(self) -> bool:
        return self.store is not None

    @property
    def standalone(self) -> bool:
        """Static discovery with no peers: a cluster of one, with no network listener."""
        return self.discovery == "static" and not self.peers

    def resolved_secret(self, environ: dict[str, str] | None = None) -> bytes | None:
        if self.secret is not None:
            return self.secret
        value = (os.environ if environ is None else environ).get(self.secret_env, "")
        return value.encode() if value else None

    def static_peers(self) -> dict[str, str]:
        """The peer list with a port on every address."""
        return {
            member: with_port(address, self.cluster_port) for member, address in self.peers.items()
        }

    @classmethod
    def from_env(cls, environ: dict[str, str] | None = None, **arguments: Any) -> "Settings":
        env = os.environ if environ is None else environ
        known = {f.name for f in fields(cls)}
        unknown = sorted(set(arguments) - known)
        if unknown:
            raise ConfigurationError(f"unknown setting(s): {', '.join(unknown)}")
        values: dict[str, Any] = {}
        for name, parse in ENV_PARSERS.items():
            raw = env.get("DEFERD_" + name.upper(), "").strip()
            if raw:
                try:
                    values[name] = parse(raw)
                except (ValueError, ConfigurationError) as e:
                    raise ConfigurationError(f"DEFERD_{name.upper()}={raw!r}: {e}") from e
        values.update(arguments)
        if values.get("secret") is None:
            raw_secret = env.get(str(values.get("secret_env", "DEFERD_SECRET")), "")
            if raw_secret:
                values["secret"] = raw_secret.encode()
        if not values.get("app_name"):
            raise ConfigurationError(
                "app_name is required: pass app_name=... or set DEFERD_APP_NAME"
            )
        try:
            return cls(**values)
        except TypeError as e:
            raise ConfigurationError(f"invalid setting: {e}") from e

    # ---------------------------------------------------------------- checks at startup

    def validate(self, network: bool = True) -> None:
        """Raise ConfigurationError with a clear message for anything wrong. `network=False`
        skips the secret check (a simulated network in tests)."""
        if not self.app_name:
            raise ConfigurationError("app_name must not be empty")
        check_supported(self.default_durability, self.has_store)

        at_least_one = {
            "default_max_attempts": self.default_max_attempts,
            "max_pending_jobs": self.max_pending_jobs,
            "max_pending_bytes": self.max_pending_bytes,
            "max_payload_bytes": self.max_payload_bytes,
            "max_concurrency": self.max_concurrency,
            "max_backup_copies": self.max_backup_copies,
            "catch_up_burst": self.catch_up_burst,
            "max_store_candidates": self.max_store_candidates,
            "push_batch": self.push_batch,
            "handoff_batch": self.handoff_batch,
            "store_claim_batch": self.store_claim_batch,
        }
        for name, value in at_least_one.items():
            if value < 1:
                raise ConfigurationError(f"{name} must be at least 1, got {value}")
        if self.job_overhead_bytes < 0:
            raise ConfigurationError("job_overhead_bytes can't be negative")
        if self.backup_overhead_bytes < 0:
            raise ConfigurationError("backup_overhead_bytes can't be negative")
        if self.max_backup_bytes is not None and self.max_backup_bytes < 1:
            raise ConfigurationError(
                f"max_backup_bytes must be at least 1, got {self.max_backup_bytes}"
            )
        if not 0 < self.memory_high_water <= 1:
            raise ConfigurationError(
                f"memory_high_water must be above 0 and at most 1, got {self.memory_high_water}"
            )
        if self.catch_up_rate <= 0 or self.rereplication_rate <= 0:
            raise ConfigurationError("catch_up_rate and rereplication_rate must be positive")

        positive = {
            "default_timeout": self.default_timeout,
            "join_timeout": self.join_timeout,
            "heartbeat_interval": self.heartbeat_interval,
            "suspect_after": self.suspect_after,
            "dead_after": self.dead_after,
            "request_timeout": self.request_timeout,
            "query_retry": self.query_retry,
            "no_reply_timeout": self.no_reply_timeout,
            "liveness_stall": self.liveness_stall,
            "recovery_interval": self.recovery_interval,
            "cleanup_interval": self.cleanup_interval,
            "app_stale_after": self.app_stale_after,
        }
        for name, value in positive.items():
            if value <= timedelta():
                raise ConfigurationError(f"{name} must be positive, got {value}")
        for name, value in (
            ("takeover_delay", self.takeover_delay),
            ("min_grace", self.min_grace),
            ("takeover_stagger", self.takeover_stagger),
            ("shutdown_grace", self.shutdown_grace),
        ):
            if value < timedelta():
                raise ConfigurationError(f"{name} can't be negative")
        if self.default_expires_after is not None and self.default_expires_after <= timedelta():
            raise ConfigurationError("default_expires_after must be positive (or None: never)")
        check_retention("finished_retention", self.finished_retention)
        if self.suspect_after > self.dead_after:
            raise ConfigurationError("suspect_after must not exceed dead_after")
        if self.heartbeat_interval >= self.suspect_after:
            raise ConfigurationError("heartbeat_interval must be shorter than suspect_after")
        for name, port in (("cluster_port", self.cluster_port), ("admin_port", self.admin_port)):
            if not 0 <= port <= 65535:
                raise ConfigurationError(f"{name} must be between 0 and 65535, got {port}")

        self._check_discovery()
        if network:
            self._check_secret()

    def _check_discovery(self) -> None:
        if not isinstance(self.discovery, str) or self.discovery == "kubernetes":
            return  # a Discovery object, or Kubernetes, which reports problems when it starts
        if self.discovery != "static":
            raise ConfigurationError(
                'discovery must be "static", "kubernetes" or a Discovery object, '
                f"got {self.discovery!r}"
            )
        if not self.peers:
            return
        names = ", ".join(sorted(self.peers))
        if not self.self_id:
            raise ConfigurationError(
                f"static discovery needs self_id (DEFERD_SELF_ID): which of {names} is this pod?"
            )
        if self.self_id not in self.peers:
            raise ConfigurationError(f"self_id {self.self_id!r} isn't in the peer list ({names})")
        for member, address in self.static_peers().items():
            host, _, port = address.rpartition(":")
            if not host or not port.isdigit() or not 0 < int(port) < 65536:
                raise ConfigurationError(
                    f"peer {member!r} has address {address!r}; expected host:port"
                )

    def _check_secret(self) -> None:
        """A secret is required, except with static discovery where every address is
        loopback (local development), which only logs a warning."""
        if self.resolved_secret() is not None or self.standalone:
            return
        if self.discovery == "static":
            hosts = [address.rpartition(":")[0] for address in self.static_peers().values()]
            hosts += [h for h in (self.bind_host, self.advertise_host) if h is not None]
            if all(is_loopback(h) for h in hosts):
                log.warning(
                    "no cluster secret (%s isn't set); allowed because every address is loopback",
                    self.secret_env,
                )
                return
            raise ConfigurationError(
                f"a cluster secret is required: set {self.secret_env} (or secret=...). "
                "It may be left out only when every address is loopback."
            )
        kind = self.discovery if isinstance(self.discovery, str) else "this"
        raise ConfigurationError(
            f"a cluster secret is required with {kind} discovery: set {self.secret_env} "
            "(for example from a Kubernetes Secret), or pass secret=..."
        )


# ---------------------------------------------------------------- parsing


def is_loopback(host: str) -> bool:
    host = host.removeprefix("[").removesuffix("]")
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def with_port(address: str, port: int) -> str:
    """Add `port` to an address that doesn't have one (IPv6 included)."""
    if address.startswith("["):
        return address if "]:" in address else f"{address}:{port}"
    if address.count(":") == 1:
        return address
    if ":" in address:  # a bare IPv6 address
        return f"[{address}]:{port}"
    return f"{address}:{port}"


UNIT_SECONDS = {"s": 1, "m": 60, "h": 3600, "d": 86400}


def parse_seconds(raw: str) -> timedelta:
    """A number of seconds, or a number with a unit: 30s, 10m, 12h, 7d."""
    raw = raw.strip()
    factor = 1
    if raw[-1:].lower() in UNIT_SECONDS:
        factor = UNIT_SECONDS[raw[-1].lower()]
        raw = raw[:-1]
    seconds = float(raw) * factor
    if seconds != seconds or abs(seconds) == float("inf"):
        raise ValueError("expected a finite number of seconds")
    return timedelta(seconds=seconds)


def parse_bool(raw: str) -> bool:
    if raw.lower() in ("1", "true", "yes", "on"):
        return True
    if raw.lower() in ("0", "false", "no", "off"):
        return False
    raise ValueError("expected true or false")


def parse_map(raw: str) -> dict[str, str]:
    """ "a=x,b=y" -> {"a": "x", "b": "y"}"""
    result: dict[str, str] = {}
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        key, sep, value = item.partition("=")
        key, value = key.strip(), value.strip()
        if not sep or not key or not value:
            raise ValueError(f"expected id=value, got {item!r}")
        if key in result:
            raise ValueError(f"{key!r} is listed twice")
        result[key] = value
    return result


def _text(raw: str) -> str:
    return raw


# Settings that can be set with DEFERD_<NAME>. The secret is read from the variable named by
# secret_env instead.
ENV_PARSERS = {
    "app_name": _text,
    "discovery": _text,
    "store": _text,
    "default_durability": Durability.parse,
    "default_timeout": parse_seconds,
    "default_max_attempts": int,
    "self_id": _text,
    "peers": parse_map,
    "nodes": parse_map,
    "bind_host": _text,
    "advertise_host": _text,
    "cluster_port": int,
    "label_selector": _text,
    "admin_host": _text,
    "admin_port": int,
    "socket": _text,
    "secret_env": _text,
    "join_timeout": parse_seconds,
    "heartbeat_interval": parse_seconds,
    "suspect_after": parse_seconds,
    "dead_after": parse_seconds,
    "takeover_delay": parse_seconds,
    "no_reply_timeout": parse_seconds,
    "request_timeout": parse_seconds,
    "query_retry": parse_seconds,
    "min_grace": parse_seconds,
    "takeover_stagger": parse_seconds,
    "rereplication_rate": float,
    "max_pending_jobs": int,
    "max_pending_bytes": int,
    "max_payload_bytes": int,
    "max_concurrency": int,
    "max_backup_copies": int,
    "max_backup_bytes": int,
    "backup_overhead_bytes": int,
    "memory_high_water": float,
    "catch_up_rate": float,
    "catch_up_burst": int,
    "finished_retention": parse_seconds,
    "recovery_interval": parse_seconds,
    "cleanup_interval": parse_seconds,
    "store_claim_batch": int,
    "allow_unsafe_store": parse_bool,
    "app_name_takeover": parse_bool,
    "app_stale_after": parse_seconds,
    "shutdown_grace": parse_seconds,
    "watchdog": parse_bool,
    "liveness_stall": parse_seconds,
    "log_level": _text,
    "log_json": parse_bool,
}
