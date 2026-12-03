"""One pod's scheduler: builds every part, and starts and stops them in the right order.

    node = await Node.build(settings, handlers, clock=Clock(), rng=random.Random())
    await node.start()
    ...
    await node.stop()

Everything that touches time, randomness or the network can be passed in, so tests build many
full nodes on one FakeClock with a simulated network.

Static discovery with no peers is a cluster of one: membership and replication run as usual,
over a transport that opens no port. MEMORY jobs work; REPLICATED ones fail with a hint to use
default_durability="memory".

With a store (settings.store), PERSISTED and DURABLE jobs are kept in it: see persistence.py.

Start order (nothing runs a job before the engine starts, and nothing is accepted before the
local socket opens, so a starting pod never runs a job it isn't sure it owns):

    store -> transport -> admin (so /healthz answers while joining) -> membership
    -> replication -> wait until joined -> claim jobs of owners that are gone -> engine
    -> local socket -> ready

An unreachable store doesn't stop the start: the pod runs without it (persisted jobs are
refused) while a background task retries; once connected it claims orphaned jobs and starts
saving state, as if it had started with the store.

Stop order, all within shutdown_grace (a step that runs out of time is abandoned and the rest
carries on; takeover recovers whatever was left behind):

    readiness off -> announce leaving -> stop accepting -> hand off jobs -> let running jobs
    finish -> wait for backups and the store to acknowledge the final states -> close everything
"""

import asyncio
import contextlib
import logging
import random
import signal
import sys
from collections import Counter
from collections.abc import Callable
from datetime import datetime, timedelta
from uuid import UUID

from deferd import metrics as m
from deferd.admin import AdminServer
from deferd.clock import Clock
from deferd.cluster.discovery.base import Discovery
from deferd.cluster.discovery.static import StaticDiscovery
from deferd.cluster.member import Member
from deferd.cluster.membership import Membership, MemberState
from deferd.cluster.network.base import Transport, TransportError
from deferd.cluster.network.tcp import TcpTransport
from deferd.cluster.network.wire import PROTOCOL_VERSION
from deferd.config import Settings
from deferd.engine.engine import Engine
from deferd.engine.executor import Executor
from deferd.engine.handlers import Handlers
from deferd.engine.watchdog import Watchdog
from deferd.errors import ConfigurationError
from deferd.jobs.durability import check_supported
from deferd.jobs.job import Job, new_incarnation
from deferd.local import LocalServer, default_endpoint
from deferd.metrics import Metrics
from deferd.persistence import Persistence
from deferd.replication.replication import Replication
from deferd.stores.base import AppRecord, JobStore, Safety
from deferd.stores.registry import resolve_store

log = logging.getLogger("deferd.node")

STANDALONE_HOST = "127.0.0.1"
BEAT = timedelta(seconds=1)  # how often the event loop records that it runs (for /healthz)
STEP_MIN = timedelta(seconds=1)  # every closing step gets at least this long
CLOSE_SHARE = 0.1  # of shutdown_grace, kept back for closing connections
CLOSE_MAX = timedelta(seconds=5)
ANNOUNCE_MAX = timedelta(seconds=2)
HANDOFF_SHARE = 0.5  # of the time before closing; running jobs get the rest
STORE_RETRY = timedelta(seconds=5)  # how often an unreachable store is tried again
STORE_LOG_EVERY = 60.0  # seconds between repeated "still unreachable" warnings
CONNECT_TIMEOUT = 30.0  # seconds one store connect may take


class LocalTransport(Transport):
    """The transport of a cluster of one: no listener, and no peer is ever reachable."""

    def __init__(self) -> None:
        self.peers: dict[str, str] = {}

    async def start(self) -> None:
        pass

    async def stop(self) -> None:
        pass

    def set_peers(self, peers: dict[str, str]) -> None:
        self.peers = dict(peers)

    def reset(self, peer: str) -> None:
        pass

    def subscribe(self, message_type, handler) -> None:
        pass

    async def send(self, to: str, message) -> None:
        raise TransportError(f"unknown peer {to!r}: this pod runs as a cluster of one")

    async def request(self, to: str, message, timeout: timedelta):
        raise TransportError(f"unknown peer {to!r}: this pod runs as a cluster of one")


def build_discovery(settings: Settings, clock: Clock, rng: random.Random) -> Discovery:
    if not isinstance(settings.discovery, str):
        return settings.discovery
    if settings.discovery == "kubernetes":
        # Imported here: the Kubernetes client is an optional extra.
        from deferd.cluster.discovery.kubernetes import KubernetesDiscovery

        return KubernetesDiscovery(
            clock, label_selector=settings.label_selector, rng=random.Random(rng.getrandbits(32))
        )
    if settings.standalone:
        self_id = settings.self_id or f"{settings.app_name}-local"
        host = settings.advertise_host or STANDALONE_HOST
        return StaticDiscovery(self_id, {self_id: f"{host}:{settings.cluster_port}"})
    assert settings.self_id is not None  # validate() checked it
    return StaticDiscovery(settings.self_id, settings.static_peers(), settings.nodes)


def split_address(address: str) -> tuple[str, int]:
    host, _, port = address.rpartition(":")
    return host.removeprefix("[").removesuffix("]"), int(port)


class Node:
    def __init__(self) -> None:
        # Set by build().
        self.settings: Settings
        self.clock: Clock
        self.rng: random.Random
        self.handlers: Handlers
        self.metrics: Metrics
        self.member: Member
        self.discovery: Discovery
        self.transport: Transport
        self.membership: Membership
        self.executor: Executor
        self.engine: Engine
        self.replication: Replication
        self.store: JobStore | None = None
        self.persistence: Persistence | None = None
        self.watchdog: Watchdog | None = None
        self.admin: AdminServer | None = None
        self.local_server: LocalServer | None = None

        self.started = False
        self.stopping = False
        self.stopped = False
        self.beat = 0.0  # clock.monotonic() when the event loop last ran the beat task
        self.tasks: list[asyncio.Task] = []
        self.stop_lock = asyncio.Lock()

    @classmethod
    async def build(
        cls,
        settings: Settings,
        handlers: Handlers,
        clock: Clock,
        rng: random.Random,
        hooks: dict | None = None,
        metrics: Metrics | None = None,
        transport: Transport | None = None,
        discovery: Discovery | None = None,
        member_id: str | None = None,
        incarnation: UUID | None = None,
        dedicated: bool = False,
        admin: bool | None = None,
        watchdog: bool | None = None,
    ) -> "Node":
        """Check the settings and build one node, ready for start().

        transport / discovery / member_id / incarnation: passed in by simulations. By default a
        TCP transport (none for a cluster of one), the configured discovery, and the identity
        discovery reports, with a new incarnation.
        dedicated: `deferd run`; adds the local socket for web workers.
        admin: serve the admin endpoints. Default: when admin_port is set and the clock is real.
        watchdog: watch for a blocked event loop. Default: settings.watchdog on a real clock.

        Raises ConfigurationError for bad settings, a handler durability this deployment can't
        keep, or Kubernetes discovery outside a cluster.
        """
        settings.validate(network=transport is None)
        for handler in handlers:
            check_supported(handler.durability, settings.has_store)
        real_clock = type(clock) is Clock

        node = cls()
        node.settings = settings
        node.clock = clock
        node.rng = rng
        node.handlers = handlers
        node.metrics = metrics if metrics is not None else Metrics()
        incarnation = incarnation if incarnation is not None else new_incarnation()

        node.discovery = (
            discovery if discovery is not None else build_discovery(settings, clock, rng)
        )
        me = await node.discovery.self_info()
        member_id = member_id or me.member_id
        host, port = split_address(me.address)
        advertised = settings.advertise_host or host
        node.member = Member(
            member_id=member_id,
            incarnation=incarnation,
            address=f"[{advertised}]:{port}" if ":" in advertised else f"{advertised}:{port}",
            node=me.node,
            zone=me.zone,
            started_at=clock.now(),
            protocol_version=PROTOCOL_VERSION,
            revision=me.revision,
        )

        if transport is None:
            if settings.standalone:
                transport = LocalTransport()
            else:
                transport = TcpTransport(
                    member_id,
                    incarnation,
                    settings.bind_host or host,
                    port,
                    clock,
                    random.Random(rng.getrandbits(32)),
                    settings.resolved_secret(),
                )
        node.transport = transport

        node.executor = Executor(clock, max_concurrency=settings.max_concurrency)
        if watchdog if watchdog is not None else settings.watchdog and real_clock:
            node.watchdog = Watchdog(
                clock,
                running=node.executor.running,
                on_lag=lambda lag: node.metrics.observe(m.EVENT_LOOP_LAG, lag),
            )
        node.membership = Membership(
            node.member,
            node.discovery,
            transport,
            clock,
            self_lag=node.watchdog.recent_lag
            if node.watchdog is not None
            else (lambda: timedelta()),
            heartbeat_interval=settings.heartbeat_interval,
            suspect_after=settings.suspect_after,
            dead_after=settings.dead_after,
            join_timeout=settings.join_timeout,
        )
        node.engine = Engine(
            clock,
            rng,
            handlers,
            node.executor,
            settings,
            member_id,
            incarnation,
            node.metrics,
            hooks,
        )
        node.replication = Replication(
            node.membership,
            transport,
            node.engine,
            clock,
            random.Random(rng.getrandbits(32)),
            settings,
            node.metrics,
        )
        node.engine.copies = node.replication
        node.engine.on_freeze = node.replication.check_after_freeze
        if settings.store is not None:
            node.store = resolve_store(settings.store, settings.app_name)
            node.persistence = Persistence(
                node.store,
                node.replication,
                node.engine,
                node.membership,
                clock,
                random.Random(rng.getrandbits(32)),
                settings,
                node.metrics,
            )
            node.engine.copies = node.persistence
        node.membership.subscribe(lambda event: node.update_member_gauge())
        node.beat = clock.monotonic()

        if admin if admin is not None else settings.admin_port != 0 and real_clock:
            node.admin = AdminServer(
                settings.admin_host,
                settings.admin_port,
                health=node.healthy,
                ready=node.ready,
                metrics=node.metrics.render,
                members=node.members_info,
                jobs=node.jobs_info,
            )
        if dedicated:
            endpoint = settings.socket or default_endpoint(settings.app_name)
            node.local_server = LocalServer(endpoint, node.engine.schedule)
        return node

    @property
    def member_id(self) -> str:
        return self.member.member_id

    @property
    def incarnation(self) -> UUID:
        return self.member.incarnation

    @property
    def standalone(self) -> bool:
        return isinstance(self.transport, LocalTransport)

    # Starting

    async def start(self) -> None:
        """Start everything in order; return once this pod is ready. On failure, whatever
        started is stopped again and the error is raised."""
        if self.started or self.stopping or self.stopped:
            raise RuntimeError("a node can be started only once")
        # Handlers may have been added since build().
        for handler in self.handlers:
            check_supported(handler.durability, self.settings.has_store)
        try:
            self.tasks.append(asyncio.create_task(self._beat(), name="deferd-liveness-beat"))
            if self.watchdog is not None:
                self.tasks.append(asyncio.create_task(self.watchdog.run(), name="deferd-watchdog"))
            if self.store is not None:
                await self.connect_or_defer(self.store)
            await self.transport.start()
            if self.admin is not None:
                await self.admin.start()
            await self.membership.start()
            await self.replication.start()
            watch_nodes = getattr(self.discovery, "watch_nodes", None)
            if watch_nodes is not None:  # Kubernetes: suspect pods on nodes that aren't Ready
                self.tasks.append(
                    asyncio.create_task(self._watch_nodes(watch_nodes), name="deferd-node-watch")
                )
            self.update_member_gauge()
            await self.membership.wait_joined()  # at most join_timeout
            if self.persistence is not None and self.persistence.connected:
                await self.persistence.start()
            self.engine.start()
            if self.persistence is not None and not self.persistence.connected:
                self.tasks.append(
                    asyncio.create_task(self.connect_store_later(), name="deferd-store-connector")
                )
            if self.local_server is not None:
                await self.local_server.start()
        except BaseException:
            await self._close()
            self.stopped = True
            raise
        self.started = True
        log.info(
            "member %s (incarnation %s) ready at %s%s",
            self.member_id,
            self.incarnation,
            self.member.address,
            "" if self.local_server is None else f"; local clients at {self.local_server.address}",
        )

    async def connect_or_defer(self, store: JobStore) -> None:
        """Connect at startup. If the store can't be reached, go on without it."""
        try:
            await self.connect_store(store)
        except ConfigurationError:
            raise
        except Exception as e:
            log.warning(
                "store %s is unreachable (%s); starting without it: persisted jobs are refused "
                "until it connects",
                redact_url(self.settings.store),
                describe(e),
            )
            assert self.persistence is not None
            self.persistence.not_connected()

    async def connect_store_later(self) -> None:
        """Try the store every STORE_RETRY until it connects, then start persistence."""
        assert self.persistence is not None and self.store is not None
        url = redact_url(self.settings.store)
        last_logged = self.clock.monotonic()
        while True:
            await self.clock.sleep_until(self.clock.now() + STORE_RETRY)
            try:
                await self.connect_store(self.store)
            except ConfigurationError as e:
                log.error(
                    "store %s connected but can't be used; persisted jobs stay refused: %s", url, e
                )
                return
            except Exception as e:
                if self.clock.monotonic() - last_logged >= STORE_LOG_EVERY:
                    last_logged = self.clock.monotonic()
                    log.warning("store %s is still unreachable (%s)", url, describe(e))
                continue
            break
        log.info("store %s connected", url)
        await self.persistence.start()
        self.persistence.connected = True

    async def connect_store(self, store: JobStore) -> None:
        await asyncio.wait_for(store.connect(), CONNECT_TIMEOUT)
        guarantees = store.guarantees()
        log.info(
            "store: safety %s, survives a store crash: %s; %s",
            guarantees.safety,
            guarantees.survives_store_crash,
            "; ".join(guarantees.notes) or "no notes",
        )
        if guarantees.safety is Safety.UNSAFE and not self.settings.allow_unsafe_store:
            raise ConfigurationError(
                "the store is configured in a way that can lose or duplicate jobs "
                f"({'; '.join(guarantees.notes)}). Fix the store's settings, or set "
                "allow_unsafe_store=True (DEFERD_ALLOW_UNSAFE_STORE=true) to run anyway."
            )
        try:
            await self.claim_app(store)
        except Exception:
            await store.close()  # so that a later try connects again from scratch
            raise

    async def claim_app(self, store: JobStore) -> None:
        """Register this application as the user of app_name in the store, or refuse to run if
        another application already uses it."""
        app_name = self.settings.app_name
        fingerprint = await self.discovery.fingerprint()
        if fingerprint is None:
            log.debug("app_name %r: no application fingerprint, so no check for a clash", app_name)
            return
        now = self.clock.now()
        description = await self.discovery.description() or fingerprint
        mine = AppRecord(app_name, fingerprint, description, now, now)
        kept = await store.claim_app(
            mine, self.settings.app_name_takeover, self.settings.app_stale_after, now
        )
        if kept.fingerprint != fingerprint:
            raise ConfigurationError(
                f'app_name "{app_name}" is already used by another application '
                f"({kept.description}, last seen {kept.last_seen.isoformat(timespec='seconds')}). "
                "Choose a different app_name, or set DEFERD_APP_NAME_TAKEOVER=1 if this app "
                "replaced it."
            )
        if kept.replaced is not None:
            log.warning(
                'app_name "%s" was used by another application (%s); this application (%s) '
                "took it over",
                app_name,
                kept.replaced,
                fingerprint,
            )
        if self.persistence is not None:
            self.persistence.app = mine
            self.persistence.app_checked = now

    async def _beat(self) -> None:
        while True:
            self.beat = self.clock.monotonic()
            await self.clock.sleep_until(self.clock.now() + BEAT)

    async def _watch_nodes(self, watch_nodes) -> None:
        try:
            await watch_nodes(self.membership.suspect)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("watching Kubernetes nodes stopped; relying on heartbeats")

    # Stopping

    async def stop(self, grace: timedelta | None = None) -> None:
        """Leave gracefully within `grace` (default shutdown_grace). Safe to call twice."""
        async with self.stop_lock:
            if self.stopped:
                return
            self.stopping = True  # /readyz now fails
            clock = self.clock
            total = self.settings.shutdown_grace if grace is None else grace
            begin = clock.now()
            end = begin + total
            work_end = end - min(total * CLOSE_SHARE, CLOSE_MAX)
            clustered = (
                self.started and not self.standalone and bool(self.membership.view().members)
            )
            try:
                if self.started:
                    # Nobody picks us as a backup any more.
                    announce_end = min(begin + min(total * CLOSE_SHARE, ANNOUNCE_MAX), work_end)
                    await within(
                        clock, announce_end, self.membership.announce_leaving(), "announce leaving"
                    )
                    # schedule() now raises SchedulerShuttingDown.
                    self.engine.stop_accepting()
                    # Our jobs go to their backups (MEMORY jobs to any pod that stays), and the
                    # copies we hold go back to their owners.
                    if clustered:
                        try:
                            report = await self.replication.hand_off(
                                begin + (work_end - begin) * HANDOFF_SHARE
                            )
                            log.info("hand-off: %s", report)
                        except Exception:
                            log.exception("hand-off failed; backups will take over")
                # Running jobs finish, or are cancelled at the deadline (back to pending).
                await self.engine.shutdown(max(work_end, clock.now()))
                # Wait until the backups acknowledged the final states.
                flush_end = min(max(work_end, clock.now() + STEP_MIN), end)
                if clustered and not await self.replication.flush(flush_end):
                    log.warning(
                        "%d state change(s) not acknowledged by backups before the shutdown "
                        "budget ran out; backups will ask the new owners",
                        self.replication.pending_pushes(),
                    )
                if self.persistence is not None and not await self.persistence.flush(flush_end):
                    log.warning(
                        "%d state change(s) not written to the store before the shutdown "
                        "budget ran out; the next owner starts from the stored state",
                        self.persistence.pending_writes(),
                    )
            finally:
                await self._close()
                self.stopped = True
                log.info("member %s stopped", self.member_id)

    async def _close(self) -> None:
        clock = self.clock
        steps = []
        if self.local_server is not None:
            steps.append(("local server", self.local_server.stop()))
        steps.append(("background tasks", cancel_tasks(self.tasks)))
        if self.persistence is not None:
            steps.append(("persistence", self.persistence.stop()))
        steps.append(("replication", self.replication.stop()))
        steps.append(("membership", self.membership.stop()))
        steps.append(("engine", self.engine.shutdown(clock.now())))
        steps.append(("transport", self.transport.stop()))
        if self.store is not None:
            steps.append(("store", self.store.close()))
        if self.admin is not None:
            steps.append(("admin server", self.admin.stop()))
        for name, step in steps:
            await within(clock, clock.now() + STEP_MIN, step, f"stop {name}")

    async def serve(self, stop: asyncio.Event | None = None, handle_signals: bool = True) -> None:
        """Start, run until SIGTERM/SIGINT (or until `stop` is set), then leave gracefully."""
        stop = stop if stop is not None else asyncio.Event()
        uninstall = on_shutdown_signal(stop.set) if handle_signals else None
        try:
            await self.start()
            await stop.wait()
        finally:
            try:
                await self.stop()
            finally:
                if uninstall is not None:
                    uninstall()

    # What the admin server shows

    def healthy(self) -> bool:
        """Liveness, called on the admin thread: the event loop ran within liveness_stall.
        A busy loop is alive; only a stuck one gets the container restarted."""
        return self.clock.monotonic() - self.beat < self.settings.liveness_stall.total_seconds()

    def ready(self) -> tuple[bool, str]:
        if self.stopping or self.stopped:
            return False, "shutting down"
        if not self.started:
            return False, "starting"
        if not self.membership.joined:
            return False, "joining the cluster"
        if self.persistence is not None and not self.persistence.up:
            return True, "ready (store unreachable)"
        return True, "ready"

    def members_info(self) -> dict:
        """Our view of the cluster, us included ("self": true), sorted by id."""
        view = self.membership.view()
        me = {
            **member_info(view.me),
            "state": "leaving" if self.membership.leaving else "alive",
            "self": True,
        }
        everyone = {
            member_id: {**member_info(member), "state": str(state), "self": False}
            for member_id, (member, state) in view.members.items()
        }
        everyone[view.me.member_id] = me
        return {
            "me": me,
            "joined": self.membership.joined,
            "members": [everyone[k] for k in sorted(everyone)],
        }

    def jobs_info(self, job_id: str | None) -> dict | None:
        """Counts by state, or one job by id (None: not held here)."""
        if job_id is None:
            owned = self.engine.owned()
            states = Counter(str(job.state) for job in owned)
            return {
                "member_id": self.member_id,
                "owned": len(owned),
                "by_state": dict(sorted(states.items())),
                "backups": len(self.replication.backups),
                "under_replicated": self.replication.under_replicated,
            }
        try:
            key = UUID(job_id)
        except ValueError:
            return None
        job = self.engine.get(key)
        if job is not None:
            return {
                "role": "owner",
                "owner": self.member_id,
                "backups": self.replication.backups_of(key),
                "job": job_info(job),
            }
        copy = self.replication.backups.get(key)
        if copy is not None:
            return {
                "role": "backup",
                "owner": copy.owner[0],
                "backups": [self.member_id],
                "job": job_info(copy.job),
            }
        return None

    def update_member_gauge(self) -> None:
        counts = Counter(state for _, (_, state) in self.membership.view().members.items())
        for state in MemberState:
            self.metrics.set(m.MEMBERS, counts.get(state, 0), {"state": str(state)})


def member_info(member: Member) -> dict:
    return {
        "member_id": member.member_id,
        "incarnation": str(member.incarnation),
        "address": member.address,
        "node": member.node,
        "zone": member.zone,
        "started_at": member.started_at.isoformat(),
    }


def job_info(job: Job) -> dict:
    def iso(t: datetime | None):
        return None if t is None else t.isoformat()

    return {
        "id": str(job.id),
        "app_name": job.app_name,
        "handler": job.handler,
        "state": str(job.state),
        "durability": job.durability.encode(),
        "attempt": job.attempt,
        "max_attempts": job.max_attempts,
        "due_at": iso(job.due_at),
        "original_due_at": iso(job.original_due_at),
        "expires_at": iso(job.expires_at),
        "created_at": iso(job.created_at),
        "updated_at": iso(job.updated_at),
        "version": job.version,
        "owner_member": job.owner_member,
        "owner_incarnation": None if job.owner_incarnation is None else str(job.owner_incarnation),
        "last_error": job.last_error,
    }


def redact_url(store: object) -> str:
    """A store URL without its password (a store object: its class name)."""
    if not isinstance(store, str):
        return type(store).__name__
    scheme, sep, rest = store.partition("://")
    authority, slash, tail = rest.partition("/")
    if "@" in authority:
        credentials, _, host = authority.rpartition("@")
        authority = f"{credentials.partition(':')[0]}@{host}" if ":" in credentials else authority
    return f"{scheme}{sep}{authority}{slash}{tail}"


def describe(error: Exception) -> str:
    return f"{type(error).__name__}: {error}" if str(error) else type(error).__name__


async def within(clock: Clock, deadline: datetime, coro, what: str) -> bool:
    """Run `coro` until `deadline`. On timeout or failure, log it and return False; the
    caller carries on either way."""
    work = asyncio.ensure_future(coro)
    timer = asyncio.ensure_future(clock.sleep_until(max(deadline, clock.now())))
    try:
        await asyncio.wait({work, timer}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        timer.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await timer
    if not work.done():
        log.warning("%s: out of time; continuing the shutdown", what)
        work.cancel()
        with contextlib.suppress(BaseException):
            await work
        return False
    if work.exception() is not None:
        log.error("%s failed; continuing", what, exc_info=work.exception())
        return False
    return True


async def cancel_tasks(tasks: list[asyncio.Task]) -> None:
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    tasks.clear()


def on_shutdown_signal(callback) -> Callable[[], None]:
    """Call `callback` on the event loop at the first SIGTERM or SIGINT (later ones are only
    logged). Returns a function that removes the handlers.

    Windows has no loop.add_signal_handler, so there we use signal.signal and hand over to the
    loop with call_soon_threadsafe. (Popen.terminate() on Windows is a hard kill no handler
    sees; Ctrl+C and Ctrl+Break arrive as SIGINT and SIGBREAK.)
    """
    loop = asyncio.get_running_loop()
    fired = False

    def on_loop(signum: int) -> None:
        nonlocal fired
        name = signal.Signals(signum).name
        if fired:
            log.warning("signal %s: already shutting down", name)
            return
        fired = True
        log.info("signal %s: shutting down gracefully", name)
        callback()

    signals = [signal.SIGTERM, signal.SIGINT]
    if hasattr(signal, "SIGBREAK"):
        signals.append(signal.SIGBREAK)  # type: ignore[attr-defined]

    if sys.platform != "win32":
        for sig in signals:
            loop.add_signal_handler(sig, on_loop, int(sig))

        def uninstall_posix() -> None:
            for sig in signals:
                loop.remove_signal_handler(sig)

        return uninstall_posix

    previous = {}
    for sig in signals:
        try:
            previous[sig] = signal.signal(
                sig, lambda signum, frame: loop.call_soon_threadsafe(on_loop, signum)
            )
        except (OSError, ValueError):  # not the main thread
            log.debug("cannot install a handler for %s", sig.name)

    def uninstall() -> None:
        for sig, old in previous.items():
            with contextlib.suppress(OSError, ValueError, TypeError):
                signal.signal(sig, old)

    return uninstall
