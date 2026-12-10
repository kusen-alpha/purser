"""The async :class:`ResourcePool` data plane.

Composes the pool services (leases, catalog, validation, admin, maintenance)
over one adapter, storage plane and coordination plane, and exposes the
public data-plane API.  The state machine in ``core.state`` remains the
single source of truth for transitions; the storage plane provides the
atomic read-check-write primitives and the coordination plane tracks
in-flight leases.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import (
    AsyncGenerator,
    AsyncIterator,
    Awaitable,
    Callable,
    Iterable,
    Sequence,
)
from dataclasses import fields as dataclass_fields, replace
from datetime import datetime
from typing import TYPE_CHECKING, Any, Generic, Literal, cast, overload
from zoneinfo import ZoneInfo

from purser.adapters.base import (
    ResourceAdapter,
)
from purser.authority import make_authority
from purser.backends.base import Coordination, StorageBackend
from purser.backends.mysql import MySqlStorage
from purser.backends.sqlite import SqliteStorage
from purser.binding import make_binding
from purser.config import (
    IMMUTABLE_POOL_FIELDS,
    MAINTENANCE_NAMES,
    ImportValidate,
    PoolConfig,
)
from purser.control.config import (
    ConfigPoller,
    ConfigSnapshot,
    ConfigStore,
    validate_compatible_manifest,
)
from purser.control.contracts import CONTROL_PROTOCOL_VERSION
from purser.core.allocator import Allocator, make_allocator
from purser.core.events import EventBus
from purser.core.health import ValidationGate
from purser.core.lease import LeaseManager
from purser.core.resource import (
    AcquireRequest,
    Lease,
    Resource,
    ResourceT,
    UsageOutcome,
)
from purser.core.scheduler import PeriodicScheduler
from purser.core.state import (
    ALLOCATABLE_STATES,
    ResourceState,
)
from purser.core.views import (
    PoolStats,
    ValidateJobCancelView,
    ValidateJobView,
)
from purser.errors import (
    BackendUnavailable,
    BadConfig,
    IsolationConflict,
    PoolEmpty,
    PoolExhausted,
    ResourceNotFound,
)
from purser.facade._helpers import (
    BatchLease,
    _now,
)
from purser.isolation import (
    PICKLE_MESSAGE,
)
from purser.pool.admin import AdminService, PoolAdminView
from purser.pool.catalog import CatalogService
from purser.pool.context import PoolContext
from purser.pool.leases import LeaseService
from purser.pool.lifecycle import LifecycleService
from purser.pool.maintenance import MaintenanceService
from purser.pool.state_ops import StateOps
from purser.pool.tasks import TaskRegistry
from purser.pool.usage import UsageService
from purser.pool.validation import ValidationService
from purser.pool.validation_jobs import ValidationJobs
from purser.pool.wait_queue import WaitQueue
from purser.results import ImportReport as ImportReport

if TYPE_CHECKING:
    from purser.facade.purser import Purser

logger = logging.getLogger("purser")


class ResourcePool(Generic[ResourceT]):
    """One named pool: a resource adapter, a storage plane and coordination."""

    @property
    def kind(self) -> str:
        """Resource adapter kind served by this pool."""

        return str(self.cfg.kind)

    @property
    def storage(self) -> StorageBackend:
        """Storage backend used by every pool service."""

        ctx = getattr(self, "_ctx", None)
        return ctx.storage if ctx is not None else self._storage

    @storage.setter
    def storage(self, value: StorageBackend) -> None:
        # Keep the services' shared holder in sync: callers (and fault-
        # injection tests) may swap the backend after construction.
        self._storage = value
        ctx = getattr(self, "_ctx", None)
        if ctx is not None:
            ctx.storage = value

    def __init__(
        self,
        name: str,
        purser: Purser,
        adapter: ResourceAdapter[Any],
        cfg: PoolConfig,
        storage: StorageBackend,
        coordination: Coordination,
        profile: str | None = None,
    ) -> None:
        self.name = name
        self.purser = purser
        self.adapter = adapter
        self.cfg = cfg
        # The profile is creation-time provenance only; ``cfg`` is the truth.
        self.profile = profile
        self.storage = storage
        self.bus = EventBus(maxsize=cfg.event_queue_size, mirror=purser.bus)
        self._coordination = coordination
        self._authority = make_authority(
            name, cfg.storage, cfg.coordination, storage, coordination
        )
        self._binding = make_binding(
            name, cfg.storage, cfg.coordination, storage, coordination
        )
        self._isolation_keys: list[tuple[Any, ...]] = []
        self._allocator: Allocator = make_allocator(cfg.allocator)
        self._leases = LeaseManager(
            heartbeat_interval=cfg.heartbeat_interval
            or max(0.01, cfg.lease_ttl / 3.0),
        )
        self._wait_queue = WaitQueue()
        self._waiters = self._wait_queue.heap
        self._scheduler = PeriodicScheduler()
        self._task_registry = TaskRegistry()
        self._validation_jobs = ValidationJobs()
        self._start_task: asyncio.Task[None] | None = None
        self._started = False
        self._control_ready = False
        self._config_version = 0
        self._adapter_manifest_id: str | None = None
        self._config_store: ConfigStore | None = None
        self._config_poller: ConfigPoller | None = None
        self._config_hint_task: asyncio.Task[None] | None = None
        self._config_hint_stop: asyncio.Event | None = None
        self._ctx = PoolContext(
            name=name,
            purser=purser,
            bus=self.bus,
            adapter=adapter,
            cfg=cfg,
            storage=storage,
            coordination=coordination,
            authority=self._authority,
            binding=self._binding,
            leases=self._leases,
            scheduler=self._scheduler,
            allocator=self._allocator,
            profile=profile,
            guard_error=self._guard_error,
            ensure_acquire_allowed=self._ensure_config_head,
        )
        self._state = StateOps(self._ctx)
        self._validation = ValidationService(
            self._ctx,
            self._state,
            gate=ValidationGate(
                stale_after=cfg.stale_after,
                background_interval=cfg.background_interval,
                sample=cfg.background_validate_sample,
            ),
            semaphore=asyncio.Semaphore(cfg.validate_workers),
            jobs=self._validation_jobs,
            spawn=self._spawn,
        )
        self._usage = UsageService(
            self._ctx, self._state, on_validation_fail=self._validation.on_failure
        )
        self._lease = LeaseService(
            self._ctx,
            self._state,
            self._usage,
            self._validation,
            wait_queue=self._wait_queue,
            counts=self.counts,
            schedule_open=self._schedule_open,
        )
        self._admin = AdminService(
            self._ctx,
            self._state,
            consumer_holds=self._lease.consumer_holds,
            validate=self._validation.validate,
            validation_fail=self._validation.on_failure,
            serve_waiters=self._notify_waiters,
            spawn=self._spawn,
        )
        self._maintenance = MaintenanceService(
            self._ctx,
            self._state,
            admin=self._admin,
            validation=self._validation,
            serve_waiters=self._notify_waiters,
            active_leases=self._leases.active,
            release=self.release,
            revoke=self._admin.force_revoke,
            is_degraded=self._lease.is_degraded,
            reconcile=self._reconcile_sweep,
        )
        self._lifecycle = LifecycleService(self)
        self._validation.bind_waker(self._notify_waiters)
        self._lease.bind(
            renew=self._renew,
            revoker=self._admin.force_revoke,
            release=self.release,
            admin_ban=self._admin.ban,
        )
        self._leases.on_expire = self._lease.on_expired
        self._leases.on_lost = self._lease.on_lost
        self._catalog = CatalogService(
            self._ctx,
            self._state,
            waiters=self._waiters,
            validate=self._validation.validate,
            start_validate_job=self._start_validate_job,
        )
        self.admin = PoolAdminView(self)
        self._register_scheduler()

    def __getstate__(self) -> Any:
        raise IsolationConflict(PICKLE_MESSAGE)

    def _ensure_process(self) -> None:
        self.purser._isolation.ensure_process()

    # -- lifecycle ---------------------------------------------------------

    def _register_scheduler(self) -> None:
        intervals = self.cfg.scheduler_intervals or {}
        defaults = {
            "quota_reset": 300.0,
            "periodic_unban": 60.0,
            "lost_gc": 300.0,
            "validating_gc": 30.0,
            "quarantine_gc": 15.0,
            "archive_gc": 3600.0,
            "expire_gc": 3600.0,
            "reconcile": 60.0,
        }
        for name in MAINTENANCE_NAMES:
            interval = float(intervals.get(name, defaults[name]))
            self._scheduler.add(
                name, interval, self._make_maintenance(name), enabled=self.purser.maintenance_enabled
            )

    def _make_maintenance(self, name: str) -> Callable[[], Any]:
        async def runner() -> None:
            await self._maintenance.run(name)

        return runner

    async def start(self) -> None:
        """Start the pool runtime (reaper, validation sampling, wake-ups)."""

        await self._lifecycle.start()

    @property
    def started(self) -> bool:
        """Whether the pool runtime (reaper, validation, wake-ups) is running."""

        return self._started

    async def _ensure_started(self, operation: str) -> None:
        await self._lifecycle.ensure_started(operation)

    async def close(self) -> None:
        """Stop background work, fail waiters and release claims."""

        await self._lifecycle.close()

    @property
    def config_store(self) -> ConfigStore:
        """Durable config API for this pool; memory pools have no config plane."""

        if not isinstance(self.storage, (SqliteStorage, MySqlStorage)):
            raise BadConfig("config versions require SQLite or MySQL storage")
        if self._config_store is None or self._config_store.storage is not self.storage:
            self._config_store = ConfigStore(self.storage, self._coordination)
        return self._config_store

    async def _start_config_runtime(self) -> None:
        """Load the database head before readiness, then poll and listen for hints."""

        if self._config_poller is not None:
            return
        state = await self.storage.control_pool_state(self.name)
        if int(state.get("protocol_version") or 1) < CONTROL_PROTOCOL_VERSION:
            return
        store = self.config_store
        poller = ConfigPoller(
            store,
            self.name,
            self.purser.instance_id,
            applied_version=self._config_version,
            adapter=self.adapter,
        )
        self._config_poller = poller
        try:
            # Startup is a synchronous apply barrier, not merely a wake-up: an
            # incompatible or corrupt head prevents this instance becoming ready.
            await poller.poll_and_apply(self._apply_config_snapshot)
            poller.start(self._apply_config_snapshot)
            self._config_hint_stop = asyncio.Event()
            self._config_hint_task = asyncio.create_task(
                self._config_hint_loop(), name=f"config-hints-{self.name}"
            )
        except BaseException:
            await self._stop_config_runtime()
            raise

    async def _stop_config_runtime(self) -> None:
        """Stop hint delivery before cancelling database work or closing storage."""

        task, self._config_hint_task = self._config_hint_task, None
        stop, self._config_hint_stop = self._config_hint_stop, None
        if stop is not None:
            stop.set()
        if task is not None:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task
        poller, self._config_poller = self._config_poller, None
        if poller is not None:
            await poller.stop()

    async def _config_hint_loop(self) -> None:
        """Treat every Redis message only as a reason to re-read the database."""

        stop = self._config_hint_stop
        while stop is None or not stop.is_set():
            try:
                async for _hint in self._coordination.control_messages(
                    self.name, "config", stop=stop
                ):
                    poller = self._config_poller
                    if poller is not None:
                        poller.wake()
            except asyncio.CancelledError:
                raise
            except Exception:
                # Pub/Sub is an optimisation.  The poller's <=5s fallback stays
                # alive while a broken subscription reconnects.
                logger.warning(
                    "config hint subscription failed for %s", self.name, exc_info=True
                )
                await asyncio.sleep(1.0)

    async def _apply_config_snapshot(self, snapshot: ConfigSnapshot) -> None:
        """Apply mutable knobs atomically in-process, then publish local identity."""

        if snapshot.head["pool"] != self.name:
            raise BadConfig("cannot apply a config snapshot for another pool")
        config = snapshot.config
        if config.kind != self.cfg.kind:
            raise BadConfig("published config kind does not match the loaded pool")
        if snapshot.manifest is None:
            raise BadConfig("control-plane v2 config requires an adapter manifest")
        validate_compatible_manifest(snapshot.manifest, self.adapter)
        version = snapshot.current_version
        manifest_id = snapshot.manifest.manifest_id
        if version <= self._config_version:
            # A database acknowledgement can fail after the local apply.  A
            # retry may repair that acknowledgement, but must never reconfigure
            # or roll the instance back to an older snapshot.
            if version != self._config_version or manifest_id != self._adapter_manifest_id:
                raise BadConfig("local config identity differs from the applied version")
            return
        local = self.cfg.to_dict()
        incoming = config.to_dict()
        for name in IMMUTABLE_POOL_FIELDS | {"kind"}:
            if local.get(name) != incoming.get(name):
                raise BadConfig(f"cannot change {name} at runtime")
        updates = {
            field.name: incoming[field.name]
            for field in dataclass_fields(PoolConfig)
            if field.name not in IMMUTABLE_POOL_FIELDS | {"kind"}
            and local.get(field.name) != incoming[field.name]
        }
        if updates:
            self.reconfigure(**updates)
        self._config_version = version
        self._adapter_manifest_id = manifest_id

    async def publish_config(
        self,
        *,
        created_by: str | None = None,
        **updates: Any,
    ) -> ConfigSnapshot:
        """CAS-publish and apply a durable config version on a v2 pool.

        Unlike :meth:`reconfigure`, this is the multi-instance API: callers get
        a snapshot only after the database head and this instance agree.  A
        concurrent publisher wins through the head's expected-version CAS.
        """

        if not await self._lease.control_enabled():
            raise BadConfig("config publication requires control-plane v2")
        immutable = IMMUTABLE_POOL_FIELDS & set(updates)
        if immutable:
            raise BadConfig(
                "cannot change " + ", ".join(sorted(immutable)) + " at runtime"
            )
        desired = self.cfg.with_overrides(**updates)
        if desired.kind != self.cfg.kind:
            raise BadConfig("cannot change kind at runtime")
        store = self.config_store
        head = await store.head(self.name)
        expected = int(head["current_version"]) if head is not None else 0
        draft = await store.create_draft(
            self.name,
            desired,
            created_by=created_by or self.purser.instance_id,
            adapter=self.adapter,
        )
        await store.publish(
            self.name,
            draft.version,
            expected_current_version=expected,
            adapter=self.adapter,
        )
        poller = self._config_poller
        if poller is None:
            raise BadConfig("pool config runtime is not started")
        applied = await poller.poll_and_apply(self._apply_config_snapshot)
        if applied is not None:
            return applied
        current = await store.current(self.name)
        if current is None:
            raise BadConfig("published config head disappeared")
        return current

    async def _ensure_config_head(self) -> None:
        """Fail closed when this instance's config/adapter identity lags the head."""

        # Runs before every acquire and every serving pass; the cached probe
        # keeps a v1 pool off the storage plane entirely.
        if not await self._lease.control_enabled():
            return
        state = await self.storage.control_pool_state(self.name)
        if int(state.get("protocol_version") or 1) < CONTROL_PROTOCOL_VERSION:
            return
        version = int(state.get("config_version") or 0)
        manifest_id = state.get("adapter_manifest_id")
        if version == self._config_version and manifest_id == self._adapter_manifest_id:
            return
        poller = self._config_poller
        if poller is None:
            raise BadConfig("control-plane v2 config runtime is not started")
        # Try to catch up before rejecting.  The poller validates the immutable
        # database snapshot and never trusts a notification payload.
        await poller.poll_and_apply(self._apply_config_snapshot)
        state = await self.storage.control_pool_state(self.name)
        if (
            int(state.get("protocol_version") or 1) < CONTROL_PROTOCOL_VERSION
            or int(state.get("config_version") or 0) != self._config_version
            or state.get("adapter_manifest_id") != self._adapter_manifest_id
        ):
            raise BadConfig("local config does not match the authoritative pool head")

    async def _drain(self) -> None:
        await self._maintenance.drain()

    # A sweeper may only reset a slot once the resource has been quiet for this
    # long: acquire bumps ``used_slots`` before the coordination lease exists,
    # and a sweep in that window would hand the same slot out twice.
    _RECONCILE_GRACE = 30.0
    _RECONCILE_LEADER_TTL = 180.0

    async def _reconcile_sweep(self) -> int:
        """Periodic, leader-elected counterpart of the start-time reconcile."""

        pool_state = await self.storage.control_pool_state(self.name)
        if int(pool_state.get("protocol_version") or 1) >= CONTROL_PROTOCOL_VERSION:
            return await self._reconcile_leases(grace=min(self.cfg.lease_ttl, self._RECONCILE_GRACE))
        if not await self._coordination.try_leader(
            self.name, "reconcile", self._RECONCILE_LEADER_TTL
        ):
            return 0
        grace = min(self.cfg.lease_ttl, self._RECONCILE_GRACE)
        return await self._reconcile_leases(grace=grace)

    async def _reconcile_leases(self, *, grace: float = 0.0) -> int:
        """Align durable holdings and rebuild the coordination projection."""

        pool_state = await self.storage.control_pool_state(self.name)
        if int(pool_state.get("protocol_version") or 1) >= CONTROL_PROTOCOL_VERSION:
            if self.cfg.fail_open:
                raise BadConfig("control-plane v2 does not support fail_open")
            from purser.control.reconciler import Reconciler

            control = self._lease.control
            return await Reconciler(self._ctx, control).reconcile(grace=grace)
        reset = 0
        states = set(ALLOCATABLE_STATES) | {ResourceState.FULL, ResourceState.DRAINING}
        async for resource in self.storage.scan(self.name, states=states):
            now = _now()
            if grace > 0 and now - resource.updated_at < grace:
                continue
            # Lease liveness is the wall-clock verdict; hosts sharing a
            # coordination plane must keep their clocks NTP-synchronised.
            live = [
                lease
                for lease in await self._coordination.leases_for(self.name, resource.id)
                if not lease._expired(now)
            ]
            target = sum(lease.slots for lease in live)
            if target == resource.slots.used_slots and (
                resource.state is not ResourceState.DRAINING or target > 0
            ):
                continue
            # The memory backend mutates the shared Slots in place, so
            # read the pre-reset count before reconciliation runs.
            used_before = resource.slots.used_slots
            if await self.storage.reset_usage(self.name, resource.id, slots=target):
                dropped = used_before - target
                if dropped > 0 and self.cfg.coordination == "memory":
                    logger.warning(
                        "reconcile on pool %r reset %s from %s to %s used slots: "
                        "memory coordination is instance-private, so a storage "
                        "shard must be owned by one live instance at a time; if "
                        "another instance still holds leases here, those slots are "
                        "now double-bookable",
                        self.name,
                        resource.id,
                        used_before,
                        target,
                    )
                reset += 1
                self.bus.publish(
                    "lease_reconciled",
                    self.name,
                    rid=resource.id,
                    data={"reason": "orphaned leases reset", "used_slots": target},
                )
        return reset

    def _spawn(self, coro: Any) -> asyncio.Task[Any]:
        """Track a fire-and-forget task so :meth:`close` can drain it."""

        return self._task_registry.spawn(coro)

    def reconfigure(self, **updates: Any) -> PoolConfig:
        """Live-update pool knobs: rebuilds the allocator, validation
        gate, heartbeat cadence and scheduler intervals from the new config.
        """

        immutable = IMMUTABLE_POOL_FIELDS & set(updates)
        if immutable:
            fields = ", ".join(sorted(immutable))
            raise BadConfig(f"cannot change {fields} at runtime")
        self._ensure_process()
        try:
            cfg = self.cfg.with_overrides(**updates)
        except BadConfig:
            raise
        except (TypeError, ValueError) as exc:
            raise BadConfig(f"invalid pool config override: {exc}") from exc
        self.cfg = cfg
        self._ctx.cfg = cfg
        self._allocator = make_allocator(cfg.allocator)
        self._ctx.allocator = self._allocator
        self._validation.reload(cfg)
        self._leases.heartbeat_interval = cfg.heartbeat_interval or max(
            0.01, cfg.lease_ttl / 3.0
        )
        self._lease.reset_rate_limits()
        self._register_scheduler()
        return cfg

    # -- maintenance loops -------------------------------------------------

    def _start_validate_job(
        self, job_id: str, rids: Sequence[str], operator: str
    ) -> ValidateJobView | Awaitable[ValidateJobView]:
        return self._validation.start_job(job_id, rids, operator)

    def validate_jobs(self) -> list[ValidateJobView]:
        """List background validation jobs."""

        return self._validation.jobs()

    def validate_job(self, job_id: str) -> ValidateJobView | None:
        """Return one validation job, or ``None`` when unknown."""

        return self._validation.job(job_id)

    def cancel_validate_job(self, job_id: str) -> ValidateJobCancelView | None:
        """Request cancellation of a running validation job."""

        return self._validation.cancel_job(job_id)

    # -- reads -------------------------------------------------------------

    async def get(self, rid: str) -> ResourceT | None:
        """Return one resource snapshot, or ``None`` when it does not exist."""

        resource = await self.storage.get(self.name, rid)
        if resource is None:
            return None
        return cast("ResourceT", self.adapter.hydrate(resource))

    async def require(self, rid: str) -> ResourceT:
        """Return one resource snapshot or raise :class:`ResourceNotFound`."""

        resource = await self.storage.get(self.name, rid)
        if resource is None:
            raise ResourceNotFound(f"{self.name}:{rid}")
        return cast("ResourceT", self.adapter.hydrate(resource))

    async def query(
        self,
        *,
        states: set[ResourceState] | None = None,
        tags: Iterable[str] | None = None,
        limit: int = 100,
        offset: int = 0,
        search: str | None = None,
        sort: str | None = None,
        order: str | None = None,
    ) -> list[ResourceT]:
        """List resources matching ``states``/``tags``/``search`` filters."""

        return cast(
            "list[ResourceT]",
            await self._catalog.query(
                states=states,
                tags=tags,
                limit=limit,
                offset=offset,
                search=search,
                sort=sort,
                order=order,
            ),
        )

    def iter_resources(
        self,
        *,
        states: set[ResourceState] | None = None,
        tags: Iterable[str] | None = None,
        search: str | None = None,
        batch_size: int = 100,
    ) -> AsyncGenerator[ResourceT, None]:
        """Stream matching resources in storage-friendly batches."""

        return cast(
            "AsyncGenerator[ResourceT, None]",
            self._catalog.iter_resources(
                states=states, tags=tags, search=search, batch_size=batch_size
            ),
        )

    async def count_matching(
        self,
        *,
        states: set[ResourceState] | None = None,
        tags: Iterable[str] | None = None,
        search: str | None = None,
    ) -> int:
        """Count resources matching the same filters as :meth:`query`."""

        return await self._catalog.count_matching(
            states=states, tags=tags, search=search
        )

    async def batches(self) -> list[dict[str, Any]]:
        """Import batches recorded by this pool."""

        return await self._catalog.batches()

    @overload
    async def counts(self, *, by_name: Literal[False] = False) -> dict[ResourceState, int]: ...

    @overload
    async def counts(self, *, by_name: Literal[True]) -> dict[str, int]: ...

    async def counts(self, *, by_name: bool = False) -> dict[Any, int]:
        """State histogram (or per-state-name counts when ``by_name``)."""

        if by_name:
            return await self._catalog.counts(by_name=True)
        return await self._catalog.counts(by_name=False)

    async def stats(self) -> PoolStats:
        """Totals, state counts, open resources and health summary."""

        return await self._catalog.stats()

    def describe(self, resource: Resource, *, secret: bool = False) -> dict[str, Any]:
        """Public dict view of ``resource``; payload fields are masked by default."""

        return self._catalog.describe(resource, secret=secret)

    async def leases(self, rid: str | None = None) -> list[Lease[ResourceT]]:
        """Live leases, optionally restricted to one resource."""

        return cast("list[Lease[ResourceT]]", await self._catalog.leases(rid))

    async def lease_by_token(self, token: str) -> Lease[ResourceT] | None:
        """Local live lease first, then the coordination plane.

        Returning the local object matters for ``renew``/``release``: they
        mutate it.  Leases issued by other instances only exist in the
        coordination plane and come back as detached copies.
        """

        lease = self._leases.get(token)
        if lease is not None:
            return cast("Lease[ResourceT]", lease)
        sampled = self._lease.stateless_lease(token)
        if sampled is not None:
            return cast("Lease[ResourceT]", sampled)
        return cast(
            "Lease[ResourceT] | None",
            await self._coordination.get_lease(self.name, token),
        )

    async def upsert(
        self,
        records: Sequence[dict[str, Any] | Resource],
        *,
        dedup_key: str = "id",
        source: str = "manual",
        operator: str = "system",
        fail_fast: bool = False,
        import_validate: ImportValidate | str | None = None,
        batch_id: str | None = None,
    ) -> ImportReport:
        """Bulk import dict specs or Resources with dedup and optional validation."""

        return await self._catalog.upsert(
            records,
            dedup_key=dedup_key,
            source=source,
            operator=operator,
            fail_fast=fail_fast,
            import_validate=import_validate,
            batch_id=batch_id,
        )

    async def generate(
        self,
        specs: Sequence[dict[str, Any] | Resource],
        *,
        source: str = "builtin",
        operator: str = "system",
    ) -> ImportReport:
        """Build resources from adapter specs and import them with validation."""

        return await self._catalog.generate(
            specs, source=source, operator=operator
        )

    async def _restore_resources(
        self, records: Sequence[Any], *, conflict: str, operator: str
    ) -> dict[str, Any]:
        return await self._catalog._restore_resources(
            records, conflict=conflict, operator=operator
        )

    async def acquire(
        self, req: AcquireRequest | None = None, **kwargs: Any
    ) -> Lease[ResourceT]:
        """Acquire one lease; ``req`` is never mutated.

        Keyword arguments build an :class:`AcquireRequest` when ``req`` is
        omitted; both paths run the same ``__post_init__`` validation.
        """

        await self._ensure_started("acquire")
        await self._ensure_config_head()
        unknown = set(kwargs) - set(AcquireRequest.__dataclass_fields__)
        if unknown:
            fields = ", ".join(sorted(unknown))
            raise TypeError(f"acquire() got unexpected keyword argument(s): {fields}")
        # Rebuild through the constructor so __post_init__ validation applies to
        # keyword fields too, and a reusable request is never mutated.
        request = replace(req, **kwargs) if req is not None else AcquireRequest(**kwargs)
        request.ensure_trace()
        self.purser.metrics.inc(f"pool.{self.name}.acquire_total")
        if not isinstance(request.slots, int) or request.slots <= 0:
            raise BadConfig("slots must be a positive integer")
        if request.use_limit is not None and request.use_limit < 0:
            raise BadConfig("use_limit must be >= 0")
        return cast("Lease[ResourceT]", await self._lease.acquire(request))

    async def enable_control_plane(self, *, backfill: bool = False) -> int:
        """Switch to v2 after writers stop, optionally importing exact legacy leases."""

        if self.cfg.storage not in ("sqlite", "mysql") or self.cfg.coordination != "redis":
            raise BadConfig("control-plane v2 requires SQLite/MySQL + Redis")
        if self.cfg.fail_open:
            raise BadConfig("control-plane v2 does not support fail_open")
        if await self._lease.control_enabled():
            await self._start_config_runtime()
            return CONTROL_PROTOCOL_VERSION
        legacy = await self._coordination.active(self.name)
        if not backfill and (legacy or self._leases.active()):
            raise BadConfig(
                f"pool {self.name!r} must be drained before enabling control-plane v2"
            )
        leases = None
        if backfill:
            leases = [
                {
                    "pool": lease.pool,
                    "rid": lease.rid,
                    "token": lease.token,
                    "consumer": lease.consumer,
                    "slots": lease.slots,
                    "started_at": lease.started_at,
                    "expires_at": lease.expires_at,
                    "heartbeat_at": lease.heartbeat_at,
                    "priority": lease.priority,
                    "use_limit": lease.use_limit,
                    "used": lease.used,
                    "target": lease.target,
                    "trace_id": lease.trace_id,
                    "outcome": (
                        lease.outcome.value
                        if isinstance(lease.outcome, UsageOutcome)
                        else str(lease.outcome or "ok")
                    ),
                }
                for lease in legacy
            ]
        version: int = await self._lease.control.store.enable_control_plane(
            self.name, legacy_leases=leases
        )
        # The lease path caches "not migrated" for one cutover-poll interval;
        # this instance has just flipped, so drop the stale probe now.
        self._lease.invalidate_control_probe()
        if backfill:
            for lease in legacy:
                self._leases.unregister(lease.token)
                try:
                    await self._coordination.unregister_lease(self.name, lease.token)
                except BackendUnavailable:
                    logger.warning("delayed legacy redis cleanup for token %s", lease.token)
        await self._start_config_runtime()
        return version

    async def _notify_waiters(self, limit: int = 64) -> int:
        """Serve this instance's waiter heap in priority order."""
        await self._ensure_config_head()
        return await self._lease.serve_waiters(limit)

    async def _renew(self, lease: Lease[Any], used: int | None = None) -> bool:
        return await self._lease.renew(lease, used)

    # -- lease() context manager ------------------------------------------

    @contextlib.asynccontextmanager
    async def lease(
        self, req: AcquireRequest | None = None, **kwargs: Any
    ) -> AsyncIterator[Lease[ResourceT]]:
        """Recommended path: acquire now, always release at block exit."""

        lease = await self.acquire(req, **kwargs)
        try:
            yield lease
        finally:
            await self.release(lease, outcome=lease.outcome, used=lease.used)

    # -- release and usage feedback ---------------------------------------

    async def release(
        self,
        lease: Lease[Any],
        *,
        outcome: UsageOutcome | str | None = None,
        used: int | None = None,
        latency_ms: float | None = None,
    ) -> bool:
        """Return a lease and optionally report its outcome, usage and latency.

        ``latency_ms`` on an OK outcome feeds the resource's health EWMA, so
        real traffic reinforces (or corrects) probe-based scoring.
        """

        return await self._lease.release(
            lease, outcome=outcome, used=used, latency_ms=latency_ms
        )

    async def release_consumer(
        self,
        consumer: str,
        *,
        outcome: UsageOutcome | str = UsageOutcome.OK,
        operator: str = "system",
    ) -> list[Lease[ResourceT]]:
        """Release every live lease held by ``consumer``."""

        return cast(
            "list[Lease[ResourceT]]",
            await self._lease.release_consumer(
                consumer, outcome=outcome, operator=operator
            ),
        )

    # -- hooks / callbacks ------------------------------------------------

    def _guard_error(self, context: str, error: Exception) -> None:
        logger.warning("%s hook failed for pool %s: %s", context, self.name, error)
        try:
            asyncio.get_running_loop().create_task(
                self.adapter.on_error(context, error)
            )
        except Exception as exc:
            logger.debug("on_error hook not scheduled: %s", exc)

    # -- validation --------------------------------------------------------

    # -- operations --------------------------------------------------------

    # -- misc --------------------------------------------------------------

    def _schedule_open(self, resource: Resource, now: float) -> bool:
        if resource.schedule_window is None:
            return True
        tzinfo = ZoneInfo(self.cfg.timezone)
        current = datetime.fromtimestamp(now, tzinfo).strftime("%H:%M")
        start, end = resource.schedule_window
        if start <= end:
            return bool(start <= current <= end)
        return bool(current >= start or current <= end)  # overnight window


    async def acquire_many(
        self,
        n: int,
        *,
        req: AcquireRequest | None = None,
        mode: Literal["atomic", "best_effort"] = "atomic",
        n_min: int | None = None,
        timeout: float | None = None,
    ) -> BatchLease[ResourceT]:
        """Acquire up to ``n`` leases without mutating ``req``.

        ``atomic`` releases everything when a step fails; ``best_effort`` keeps
        what it got and raises :class:`PoolExhausted` below ``n_min``
        (defaults to ``n``).  ``timeout`` overrides ``req.timeout``.
        """

        await self._ensure_started("acquire_many")
        if not isinstance(n, int) or isinstance(n, bool) or n <= 0:
            raise BadConfig("n must be a positive integer")
        if mode not in ("atomic", "best_effort"):
            raise BadConfig(
                f"unknown acquire mode {mode!r}; expected 'atomic' or 'best_effort'"
            )
        minimum = n if n_min is None else n_min
        if not isinstance(minimum, int) or isinstance(minimum, bool) or minimum <= 0:
            raise BadConfig("n_min must be a positive integer")
        if minimum > n:
            raise BadConfig(f"n_min ({minimum}) cannot exceed n ({n})")
        basis = req if req is not None else AcquireRequest()
        if not isinstance(basis.slots, int) or basis.slots <= 0:
            raise BadConfig("slots must be a positive integer")
        if timeout is not None:
            basis = replace(basis, timeout=timeout)
        leased: list[Lease[ResourceT]] = []
        try:
            for _ in range(n):
                try:
                    leased.append(await self.acquire(basis))
                except (PoolExhausted, PoolEmpty):
                    if mode != "best_effort":
                        raise
                    break
            if len(leased) < minimum:
                raise PoolExhausted(
                    f"only got {len(leased)}/{n} (n_min={minimum})"
                )
            return BatchLease(leased)
        except Exception:
            for lease in reversed(leased):
                try:
                    await self.release(lease)
                except Exception as exc:
                    logger.warning(
                        "acquire_many rollback failed for pool %s: %s",
                        self.name,
                        exc,
                    )
            raise

    async def renew(self, lease: Lease[Any], *, used: int | None = None) -> float:
        """Extend one lease and return its new ``expires_at``.

        ``used`` reports the holder's usage count; the lease keeps the higher
        of the two so retries and out-of-order reports cannot lower it.

        Raises :class:`LeaseLimitReached` when the reported ``used`` exceeds
        ``use_limit`` (or the lease allows zero uses) or when
        ``max_lease_duration`` is exhausted, and :class:`LeaseLost` when the
        coordination plane no longer knows the token.
        """

        await self._renew(lease, used)
        return float(lease.expires_at)

    async def ban(
        self, lease: Lease[Any], *, reason: str, operator: str = "system"
    ) -> bool:
        """Report BANNED usage and retire the resource in one step.

        Other live leases of the resource are revoked.  A resource that is
        already banned or archived returns ``False``; releasing the same token
        twice stays idempotent, so the ban still applies.
        """

        return await self._lease.ban(lease, reason=reason, operator=operator)

