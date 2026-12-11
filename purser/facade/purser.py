"""The :class:`Purser` composition root.

``Purser`` owns the pool registry, the adapter registry, cross-pool bundles,
backup/restore and the instance lifecycle (start/close).  The acquisition
pipeline, wait queue, heartbeat and reaping live in ``purser.pool``; bundle
orchestration lives in ``purser.facade.bundle``.
"""

from __future__ import annotations

import asyncio
import contextlib
import math
import uuid
from collections.abc import (
    AsyncIterator,
    Mapping,
)
from typing import TYPE_CHECKING, Any, overload

from purser.adapters.base import (
    ResourceAdapter,
    ResourceAdapterRegistry,
    builtin_adapter_factories,
    default_adapter_factories,
)
from purser.backends.base import Coordination, StorageBackend
from purser.backends.coordination import MemoryCoordination, RedisCoordination
from purser.backends.memory import MemoryStorage
from purser.backends.sqlite import SqliteStorage
from purser.config import (
    BundleMode,
    CoordinationKind,
    PoolConfig,
    StorageKind,
    _coerce_kind,
    apply_adapter_defaults,
    resolve_pool_config,
)
from purser.core.audit import AuditLog
from purser.core.bundle import (
    BundleFairness,
    BundleLease,
    BundleRequest,
)
from purser.core.bundle_store import BundleStore
from purser.core.events import EventBus
from purser.core.health import ProbeGuard
from purser.core.resource import ResourceT, UsageOutcome
from purser.core.usage import UsageLedger
from purser.core.views import (
    ActiveUsageGroup,
    PoolUsage,
    UsageReport,
)
from purser.crypto import SecretCodec, load_or_create_key
from purser.errors import (
    BadConfig,
    BadState,
    IsolationConflict,
    PoolExists,
    PoolNotFound,
)
from purser.facade._helpers import (
    _T,
    BACKUP_FORMAT,
    BACKUP_VERSION,
    _FairWaiter,
    _now,
)
from purser.facade.bundle import BundleService
from purser.idempotency import IdempotencyStore, RedisIdempotencyStore
from purser.isolation import (
    PICKLE_MESSAGE,
    IsolationGuard,
    mysql_connection_identity,
    mysql_identity,
    redis_client_identity,
    redis_identity,
    resource_adapter_identity,
    sqlite_identity,
)
from purser.metrics import Metrics
from purser.pool.pool import ResourcePool
from purser.protocols import MISSING

if TYPE_CHECKING:
    from purser.control.config import ConfigSnapshot, ConfigStore


def _adapter_kind(kind: str | type[ResourceAdapter[Any]]) -> str:
    """Resolve a pool kind from a string or an adapter class."""

    if isinstance(kind, str):
        return kind
    if isinstance(kind, type) and issubclass(kind, ResourceAdapter):
        return str(kind.kind)
    raise TypeError(
        "kind must be a resource-kind string or a ResourceAdapter subclass, "
        f"not {type(kind).__name__}"
    )


def _resolve_adapter(
    purser: Purser, kind: str | type[ResourceAdapter[Any]]
) -> tuple[str, ResourceAdapter[Any]]:
    """Resolve a kind string/class to ``(kind_name, adapter)``.

    A class either matches the registered adapter for its kind or, when the
    kind is still unknown, is instantiated and registered on the spot.
    """

    kind_name = _adapter_kind(kind)
    if isinstance(kind, str):
        return kind_name, purser.adapters.get(kind_name)
    if kind_name in purser.adapters:
        adapter = purser.adapters.get(kind_name)
        if not isinstance(adapter, kind):
            raise BadConfig(
                f"kind {kind_name!r} is served by {type(adapter).__name__}, "
                f"not {kind.__name__}"
            )
        return kind_name, adapter
    adapter = kind()
    purser._register_adapter(adapter)
    return kind_name, adapter


class Purser:
    """Top-level entry point: owns pools, plugin registry, events, audit."""

    def __init__(
        self,
        *,
        maintenance_enabled: bool = True,
        event_queue_size: int = 10_000,
        usage_ledger_size: int = 50_000,
        storage: StorageKind | str = StorageKind.MEMORY,
        coordination: CoordinationKind | str = CoordinationKind.MEMORY,
        mysql_url: str | None = None,
        mysql_connection: Any = None,
        redis_url: str | None = None,
        redis_client: Any = None,
        sqlite_path: str | None = None,
        audit_path: str | None = None,
        secret_key: bytes | None = None,
        secret_key_id: str = "1",
        previous_secret_keys: dict[str, bytes | str] | None = None,
        default_adapters: str = "global",
        bundle_mode: BundleMode | str = BundleMode.ROLLBACK,
        bundle_fairness: BundleFairness | None = None,
        reservation_ttl: float = 30.0,
        bundle_gc_interval: float = 30.0,
        fairness_ttl: float = 300.0,
    ) -> None:
        if default_adapters not in ("global", "builtin", "none"):
            raise BadConfig(
                "default_adapters must be 'global', 'builtin' or 'none'"
            )
        self.bundle_mode = _coerce_kind(BundleMode, bundle_mode, "bundle_mode")
        if reservation_ttl <= 0 or bundle_gc_interval <= 0 or fairness_ttl <= 0:
            raise BadConfig(
                "reservation_ttl / bundle_gc_interval / fairness_ttl must be > 0"
            )
        self._isolation = IsolationGuard(self)
        self.instance_id = uuid.uuid4().hex
        # Set by SyncPurser: the same kernel backs the blocking facade, whose
        # start/close are not awaitable.
        self._sync_mode = False
        self._isolation.claim_many(
            [
                redis_client_identity(redis_client)
                if redis_client is not None
                else redis_identity(redis_url)
            ]
        )
        self.adapters = ResourceAdapterRegistry()
        self.bus = EventBus(maxsize=event_queue_size)
        self.usage = UsageLedger(capacity=usage_ledger_size)
        self.audit = AuditLog(sqlite_path=audit_path)
        self.metrics = Metrics()
        self.idempotency = (
            RedisIdempotencyStore(url=redis_url, client=redis_client)
            if redis_url or redis_client is not None
            else IdempotencyStore()
        )
        self._owns_idempotency = bool(redis_url) and redis_client is None
        self.probe_guard = ProbeGuard()
        self.maintenance_enabled = maintenance_enabled
        self.bundle_fairness = bundle_fairness
        self.reservation_ttl = reservation_ttl
        self.bundle_gc_interval = bundle_gc_interval
        self.fairness_ttl = fairness_ttl
        self.storage_kind = _coerce_kind(StorageKind, storage, "storage")
        self.coordination_kind = _coerce_kind(
            CoordinationKind, coordination, "coordination"
        )
        self.mysql_url = mysql_url
        self.mysql_connection = mysql_connection
        self.redis_url = redis_url
        self.redis_client = redis_client
        self.sqlite_path = sqlite_path
        self.audit_path = audit_path
        self.secret_key = secret_key
        key = secret_key
        if key is None and sqlite_path:
            key = load_or_create_key(sqlite_path)
        self._codec = SecretCodec(
            key,
            key_id=secret_key_id,
            previous_keys=dict(previous_secret_keys or {}),
        )
        self._pools: dict[str, ResourcePool[Any]] = {}
        self._bundles: dict[str, BundleLease] = {}
        self._bundle_store: BundleStore | None = None
        self._fair_heap: list[tuple[int, int, _FairWaiter]] = []
        self._fair_seq = 0
        self._bundle_gc_task: asyncio.Task[Any] | None = None
        self._bundle_service = BundleService(self)
        self._running = False
        self._ever_started = False
        # Created lazily per running loop: a Lock binds to the loop that first
        # awaits it, so building it here would break the second asyncio.run().
        self._lifecycle_lock: asyncio.Lock | None = None
        self._lifecycle_lock_loop: asyncio.AbstractEventLoop | None = None
        self._install_default_adapters(default_adapters)

    def _get_lifecycle_lock(self) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        lock = self._lifecycle_lock
        if lock is not None and self._lifecycle_lock_loop is loop:
            return lock
        lock = asyncio.Lock()
        self._lifecycle_lock = lock
        self._lifecycle_lock_loop = loop
        return lock

    def _install_default_adapters(self, mode: str) -> None:
        """Install the catalog subset selected by ``default_adapters``."""

        if mode == "none":
            return
        from purser.adapters.proxy import ProxyAdapter

        catalog = (
            default_adapter_factories()
            if mode == "global"
            else builtin_adapter_factories()
        )
        for kind, build in catalog.items():
            adapter = build()
            if isinstance(adapter, ProxyAdapter) and kind == adapter.kind:
                # ProbeGuard is per-Purser; catalog factories are process-wide.
                adapter.probe_guard = self.probe_guard
            self.adapters.register(adapter)

    def __getstate__(self) -> Any:
        raise IsolationConflict(PICKLE_MESSAGE)

    def _ensure_process(self) -> None:
        self._isolation.ensure_process()

    # -- plugins / pools ---------------------------------------------------

    def _register_adapter(self, adapter: ResourceAdapter) -> None:
        self._ensure_process()
        kind = adapter.kind
        clashes = sorted(
            name for name, pool in self._pools.items() if pool.kind == kind
        )
        if clashes:
            raise BadConfig(
                f"kind {kind!r} already serves pool(s) {', '.join(clashes)}; "
                "delete those pools before registering a new adapter"
            )
        identity = resource_adapter_identity(adapter)
        self._isolation.claim_many([identity])
        try:
            self.adapters.register(adapter)
        except BaseException:
            self._isolation.release_many([identity[0]])
            raise

    async def register_adapter(self, adapter: ResourceAdapter) -> None:
        """Register an adapter for this instance."""

        self._register_adapter(adapter)

    def _pool_isolation_entries(
        self, cfg: PoolConfig, adapter: ResourceAdapter[Any]
    ) -> list[Any]:
        """Scheduling-plane identities this pool would actually use."""

        entries: list[Any] = []
        if cfg.storage == "sqlite":
            entries.append(sqlite_identity(self.sqlite_path))
        elif cfg.storage == "mysql":
            entries.append(
                mysql_connection_identity(self.mysql_connection)
                if self.mysql_connection is not None
                else mysql_identity(self.mysql_url)
            )
        if cfg.coordination == "redis":
            entries.append(
                redis_client_identity(self.redis_client)
                if self.redis_client is not None
                else redis_identity(self.redis_url)
            )
        entries.append(resource_adapter_identity(adapter))
        return entries

    def _release_pool_claims(self, pool: ResourcePool[Any]) -> None:
        keys = pool._isolation_keys
        if keys:
            pool._isolation_keys = []
            self._isolation.release_many(keys)

    def _make_storage(self, cfg: PoolConfig) -> StorageBackend:
        if cfg.storage == "memory":
            return MemoryStorage()
        if cfg.storage == "sqlite":
            if not self.sqlite_path:
                raise BadConfig(
                    "storage='sqlite' requires sqlite_path; refusing to fall "
                    "back to a silent in-memory database"
                )
            return SqliteStorage(
                path=self.sqlite_path,
                codec=self._codec,
                secret_fields=cfg.secret_fields,
            )
        if cfg.storage == "mysql":
            from purser.backends.mysql import MySqlStorage

            if cfg.secret_fields and self._codec.ephemeral:
                raise BadConfig(
                    "storage='mysql' with secret_fields requires an explicit "
                    "secret_key (or PURSER_SECRET_KEY); an ephemeral key would "
                    "make encrypted payloads unreadable by other instances"
                )
            return MySqlStorage(
                url=self.mysql_url,
                connection=self.mysql_connection,
                codec=self._codec,
                secret_fields=cfg.secret_fields,
            )
        raise BadConfig(f"unknown storage {cfg.storage!r}")

    def _make_coordination(self, cfg: PoolConfig) -> Coordination:
        if cfg.coordination == "memory":
            return MemoryCoordination()
        if cfg.coordination == "redis":
            return RedisCoordination(
                url=self.redis_url,
                client=self.redis_client,
            )
        raise BadConfig(f"unknown coordination {cfg.coordination!r}")

    @overload
    async def create_pool(
        self,
        name: str,
        kind: type[ResourceAdapter[ResourceT]],
        *,
        config: PoolConfig | Mapping[str, Any] | None = None,
        profile: str | Mapping[str, Any] | None = None,
        **overrides: Any,
    ) -> ResourcePool[ResourceT]: ...

    @overload
    async def create_pool(
        self,
        name: str,
        kind: str,
        *,
        config: PoolConfig | Mapping[str, Any] | None = None,
        profile: str | Mapping[str, Any] | None = None,
        **overrides: Any,
    ) -> ResourcePool[Any]: ...

    def _create_pool(
        self,
        name: str,
        kind: str | type[ResourceAdapter[Any]],
        *,
        config: PoolConfig | Mapping[str, Any] | None = None,
        profile: str | Mapping[str, Any] | None = None,
        **overrides: Any,
    ) -> ResourcePool[Any]:
        """Create a pool.

        Pass the adapter class to bind the pool's resource type statically;
        an unregistered kind is registered on the spot::

            pool = await ps.create_pool("local", LocalAdapter)

        A kind string stays available for fully dynamic setups::

            await ps.create_pool("proxies", "proxy", lease_ttl=120)
            await ps.create_pool("proxies", "proxy", profile="validated")

        ``defaults`` (instance storage/coordination) → ``profile`` → ``config``
        → keyword ``overrides``; later sources win.
        """

        self._ensure_process()
        if name in self._pools:
            raise PoolExists(f"pool {name!r} already exists")
        kind_name, adapter = _resolve_adapter(self, kind)
        selected_profile = profile
        if selected_profile is None and isinstance(config, Mapping):
            selected_profile = config.get("profile")
        profile_label = selected_profile if isinstance(selected_profile, str) else None
        defaults = {
            "storage": self.storage_kind,
            "coordination": self.coordination_kind,
        }
        cfg = resolve_pool_config(
            kind_name,
            profile=profile,
            config=config,
            overrides=overrides,
            defaults=defaults,
        )
        cfg = apply_adapter_defaults(cfg, adapter)
        entries = self._pool_isolation_entries(cfg, adapter)
        self._isolation.claim_many(entries)
        keys = list(
            dict.fromkeys(entry[0] for entry in entries if entry is not None)
        )
        try:
            storage = self._make_storage(cfg)
            coordination = self._make_coordination(cfg)
            pool = ResourcePool(
                name,
                self,
                adapter,
                cfg,
                storage,
                coordination,
                profile=profile_label,
            )
        except BaseException:
            self._isolation.release_many(keys)
            raise
        pool._isolation_keys = keys
        self._pools[name] = pool
        if self._running:
            pool._start_task = asyncio.create_task(pool.start())
        self.audit.record(
            operator="system", action="create_pool", pool=name,
            detail={
                "kind": kind_name,
                "profile": profile_label,
                "storage": cfg.storage,
                "coordination": cfg.coordination,
            },
        )
        pool.bus.publish("pool_created", name)
        return pool

    async def create_pool(
        self,
        name: str,
        kind: str | type[ResourceAdapter[Any]],
        *,
        config: PoolConfig | Mapping[str, Any] | None = None,
        profile: str | Mapping[str, Any] | None = None,
        **overrides: Any,
    ) -> ResourcePool[Any]:
        """Create a pool and return its handle.

        ``pool = await ps.create_pool("proxies", "proxy")``
        """

        return self._create_pool(
            name, kind, config=config, profile=profile, **overrides
        )

    @overload
    async def get_pool(self, name: str, *, default: _T) -> ResourcePool[Any] | _T: ...

    @overload
    async def get_pool(self, name: str, *, default: Any = MISSING) -> ResourcePool[Any]: ...

    def _get_pool(self, name: str, *, default: Any = MISSING) -> Any:
        """Return an existing pool, or ``default`` / raise ``PoolNotFound``.

        ``await ps.get_pool("proxies")``               -> existing pool, else ``PoolNotFound``
        ``await ps.get_pool("proxies", default=None)`` -> existing pool, else ``None``
        """

        self._ensure_process()
        existing = self._pools.get(name)
        if existing is not None:
            return existing
        if default is MISSING:
            raise PoolNotFound(f"pool {name!r} does not exist")
        return default

    async def get_pool(self, name: str, *, default: Any = MISSING) -> Any:
        """Return an existing pool, or ``default`` / raise ``PoolNotFound``."""

        return self._get_pool(name, default=default)

    async def pool(self, name: str) -> ResourcePool[Any]:
        """Return one registered pool; raises ``PoolNotFound`` when absent."""

        return await self.get_pool(name)

    @overload
    async def ensure_pool(
        self,
        name: str,
        kind: type[ResourceAdapter[ResourceT]],
        *,
        config: PoolConfig | Mapping[str, Any] | None = None,
        profile: str | Mapping[str, Any] | None = None,
        **overrides: Any,
    ) -> ResourcePool[ResourceT]: ...

    @overload
    async def ensure_pool(
        self,
        name: str,
        kind: str,
        *,
        config: PoolConfig | Mapping[str, Any] | None = None,
        profile: str | Mapping[str, Any] | None = None,
        **overrides: Any,
    ) -> ResourcePool[Any]: ...

    async def ensure_pool(
        self,
        name: str,
        kind: str | type[ResourceAdapter[Any]],
        *,
        config: PoolConfig | Mapping[str, Any] | None = None,
        profile: str | Mapping[str, Any] | None = None,
        **overrides: Any,
    ) -> ResourcePool[Any]:
        """Return pool ``name``, creating it with ``kind`` when absent.

        Existing pools win: ``config`` / ``profile`` / ``overrides`` are ignored
        for a pool that already exists, but ``kind`` must still match. Use
        :meth:`create_pool` when creating a duplicate should raise
        ``PoolExists``.
        """

        self._ensure_process()
        kind_name = _adapter_kind(kind)
        existing = self._pools.get(name)
        if existing is not None:
            if existing.kind != kind_name:
                raise BadConfig(
                    f"pool {name!r} serves kind {existing.kind!r}, "
                    f"not {kind_name!r}"
                )
            return existing
        _resolve_adapter(self, kind)
        return await self.create_pool(
            name, kind_name, config=config, profile=profile, **overrides
        )

    @property
    def pools(self) -> Mapping[str, ResourcePool[Any]]:
        """Snapshot of locally registered pools; later changes are not reflected."""

        return dict(self._pools)

    async def pool_names(self) -> list[str]:
        return list(self._pools)

    async def config_store(self, pool: str) -> ConfigStore:
        """Return one pool's durable config API (SQLite/MySQL only)."""

        return (await self.get_pool(pool)).config_store

    async def publish_config(
        self, pool: str, *, created_by: str | None = None, **updates: Any
    ) -> ConfigSnapshot:
        """Publish and apply one immutable config version across pool instances."""

        pool_obj = await self.get_pool(pool)
        return await pool_obj.publish_config(created_by=created_by, **updates)

    # -- cross-pool bundles -----------------------------------------

    @contextlib.asynccontextmanager
    async def bundle(
        self,
        request: BundleRequest | dict[str, Any],
        **overrides: Any,
    ) -> AsyncIterator[BundleLease]:
        """Atomic bundle acquire/release context manager."""

        bundle_lease = await self.acquire_bundle(request, **overrides)
        try:
            yield bundle_lease
        finally:
            await self.release_bundle(bundle_lease)

    async def acquire_bundle(
        self,
        request: BundleRequest | dict[str, Any],
        **overrides: Any,
    ) -> BundleLease:
        """Acquire one lease per bundle slot across pools (opt-in v2).

        Default ``rollback`` mode: scarce/declared order, rollback + jittered
        retry, ``best_effort`` partials.  With ``bundle_mode="two_phase"`` (or
        ``strict=True``) members are assembled in a deterministic global order
        and confirmed atomically on the reservation store.  With
        ``bundle_fairness`` configured, admission is gated by quota and
        per-pool headroom before any member is taken.  All advanced paths are
        off by default.
        """

        return await self._bundle_service.acquire(request, **overrides)

    async def release_bundle(
        self,
        bundle: BundleLease,
        *,
        outcome_by_pool: dict[str, UsageOutcome] | None = None,
        used_by_pool: dict[str, int] | None = None,
    ) -> None:
        """Release every member lease of a bundle (reversed acquisition order)."""

        await self._bundle_service.release(
            bundle,
            outcome_by_pool=outcome_by_pool,
            used_by_pool=used_by_pool,
        )

    async def gc_bundles(self) -> dict[str, int]:
        """Keep live bundle markers fresh, then sweep expired reservations."""

        return await self._bundle_service.gc()

    # -- usage report (R1) -------------------------------------------------

    async def report_usage(
        self,
        *,
        since: float | None = None,
        until: float | None = None,
        group_by: str = "consumer",
        pool: str | None = None,
        limit: int = 20,
    ) -> UsageReport:
        """Aggregate completed leases plus the current arena snapshot.

        History comes from the bounded in-memory usage ledger: one row per
        returned (or force-revoked) lease, evicted oldest-first at capacity.
        Active leases and pool load are read live, so the report mixes
        historical usage with the present bottleneck view.
        """

        self._ensure_process()
        if group_by not in ("consumer", "target", "pool", "kind"):
            raise BadConfig(
                f"unknown group_by {group_by!r}; use consumer/target/pool/kind"
            )
        if not isinstance(limit, int) or limit < 1:
            raise BadConfig("limit must be an integer >= 1")
        for name, value in (("since", since), ("until", until)):
            if value is not None and (
                not isinstance(value, (int, float)) or not math.isfinite(value)
            ):
                raise BadConfig(f"{name} must be a finite epoch")
        if since is not None and until is not None and since > until:
            raise BadConfig("since must be <= until")
        names = [pool] if pool else list(self._pools)
        for name in names:
            if name not in self._pools:
                raise PoolNotFound(name)

        snapshot = self.usage.snapshot(
            since=since, until=until, group_by=group_by, pool=pool, limit=limit
        )
        active_groups: dict[str, dict[str, Any]] = {}
        pools: list[PoolUsage] = []
        for name in names:
            item = self._pools[name]
            active = await item._coordination.active(name)
            for lease in active:
                if group_by == "consumer":
                    key = lease.consumer or "(anonymous)"
                elif group_by == "target":
                    key = lease.target or "(no target)"
                elif group_by == "pool":
                    key = name
                else:
                    key = item.cfg.kind
                row = active_groups.setdefault(
                    key, {"key": key, "leases": 0, "slots": 0}
                )
                row["leases"] += 1
                row["slots"] += lease.slots
            stats = await item.stats()
            pools.append(
                {
                    "name": name,
                    "kind": item.cfg.kind,
                    "total": sum(stats["counts"].values()),
                    "counts": stats["counts"],
                    "open": stats["open"],
                    "active_leases": stats["active_leases"],
                    "waiting": stats["waiting"],
                    "avg_health": stats["avg_health"],
                }
            )
        groups: list[ActiveUsageGroup] = [
            {
                "key": str(row["key"]),
                "leases": int(row["leases"]),
                "slots": int(row["slots"]),
            }
            for row in sorted(
                active_groups.values(), key=lambda row: (-row["slots"], str(row["key"]))
            )
        ]
        return {
            "window": snapshot["window"],
            "group_by": snapshot["group_by"],
            "totals": snapshot["totals"],
            "groups": snapshot["groups"],
            "groups_total": snapshot["groups_total"],
            "truncated": snapshot["truncated"],
            "active": {"group_by": group_by, "groups": groups},
            "pools": pools,
        }

    # -- backup / restore --------------------------------------------------

    async def backup(self, *, operator: str = "system") -> dict[str, Any]:
        """Snapshot pool configs and resource state, secrets included.

        Callers must be trusted: the document carries plaintext payloads so a
        restore can reproduce resources exactly.  Leases live on the
        coordination plane and are deliberately not exported.
        """

        self._ensure_process()
        pools: list[dict[str, Any]] = []
        resources_total = 0
        for name in self._pools:
            pool = self._pools[name]
            records = []
            async for resource in pool.storage.scan(name):
                item = resource.to_dict()
                item.pop("leases", None)
                records.append(item)
            records.sort(key=lambda item: str(item.get("id", "")))
            resources_total += len(records)
            active = await pool._coordination.active(name)
            pools.append(
                {
                    "name": name,
                    "kind": pool.cfg.kind,
                    "config": pool.cfg.to_dict(),
                    "resources": records,
                    "leases": [
                        {
                            "token": lease.token,
                            "rid": lease.rid,
                            "consumer": lease.consumer,
                            "slots": lease.slots,
                            "started_at": lease.started_at,
                            "expires_at": lease.expires_at,
                            "priority": lease.priority,
                            "use_limit": lease.use_limit,
                            "used": lease.used,
                            "target": lease.target,
                            "trace_id": lease.trace_id,
                            "outcome": lease.outcome.value,
                        }
                        for lease in active
                    ],
                }
            )
        document = {
            "format": BACKUP_FORMAT,
            "version": BACKUP_VERSION,
            "schema_version": 2,
            "created_at": _now(),
            "pools": pools,
        }
        self.audit.record(
            operator=operator,
            action="backup",
            pool="*",
            detail={"pools": len(pools), "resources": resources_total},
        )
        return document

    async def restore(
        self,
        document: dict[str, Any],
        *,
        conflict: str = "skip",
        operator: str = "system",
    ) -> dict[str, Any]:
        """Recreate pools/resources from :meth:`backup` output.

        Occupancy states (new/validating/active/full/draining/lost) return as
        IDLE because leases are not migrated; banned/quarantined/suspended/
        quota-exhausted/archived states are preserved.  ``conflict="skip"``
        leaves existing resources untouched, ``"overwrite"`` applies backup
        fields.  Pool storage/coordination are deployment choices, so they are
        taken from this service rather than the backup.
        """

        self._ensure_process()
        if conflict not in ("skip", "overwrite"):
            raise BadConfig("conflict must be 'skip' or 'overwrite'")
        if not isinstance(document, dict):
            raise BadConfig("backup document must be an object")
        if document.get("format") != BACKUP_FORMAT:
            raise BadConfig("backup document has an unknown format")
        if document.get("version") != BACKUP_VERSION:
            raise BadConfig(
                f"unsupported backup version {document.get('version')!r}"
            )
        entries = document.get("pools")
        if not isinstance(entries, list):
            raise BadConfig("backup.pools must be a list")

        created_pools: list[str] = []
        reused_pools: list[str] = []
        errors: list[dict[str, Any]] = []
        imported = updated = skipped = normalized = leases_ignored = 0
        for item in entries:
            if not isinstance(item, dict):
                errors.append({"pool": None, "error": "pool entry must be an object"})
                continue
            name = str(item.get("name") or "").strip()
            kind = str(item.get("kind") or "").strip()
            records = item.get("resources", [])
            if not name or not kind or not isinstance(records, list):
                errors.append(
                    {
                        "pool": name or None,
                        "error": "pool entry needs name, kind and resources[]",
                    }
                )
                continue
            pool = self._pools.get(name)
            if pool is not None:
                if pool.cfg.kind != kind:
                    errors.append(
                        {
                            "pool": name,
                            "error": f"pool already exists with kind {pool.cfg.kind!r}",
                        }
                    )
                    continue
                reused_pools.append(name)
            else:
                raw = item.get("config")
                config = raw if isinstance(raw, dict) else {}
                config = {
                    key: value
                    for key, value in config.items()
                    if key not in ("kind", "storage", "coordination", "schema_version")
                }
                try:
                    pool = await self.create_pool(name, kind, config=config)
                except Exception as exc:
                    errors.append({"pool": name, "error": str(exc)})
                    continue
                created_pools.append(name)
            if self._running:
                await pool._ensure_started("restore")
            stats = await pool._restore_resources(
                records, conflict=conflict, operator=operator
            )
            pool_leases = item.get("leases")
            if isinstance(pool_leases, list):
                leases_ignored += len(pool_leases)
            imported += stats["imported"]
            updated += stats["updated"]
            skipped += stats["skipped"]
            normalized += stats["normalized"]
            if stats["errors"]:
                errors.extend({"pool": name, **err} for err in stats["errors"])
            self.audit.record(
                operator=operator,
                action="restore",
                pool=name,
                detail={**stats, "conflict": conflict},
            )
        return {
            "ok": True,
            "format": BACKUP_FORMAT,
            "conflict": conflict,
            "created_pools": created_pools,
            "reused_pools": reused_pools,
            "imported": imported,
            "updated": updated,
            "skipped": skipped,
            "normalized": normalized,
            "leases_ignored": leases_ignored,
            "errors": errors,
        }

    async def delete_pool(
        self, name: str, *, force: bool = False, operator: str = "system"
    ) -> dict[str, Any]:
        """Remove a pool from the registry.

        A pool with live leases is never deleted, even with ``force``: release
        or revoke them first.  ``force`` allows deleting a pool that still has
        stored resources, and flushes the backing stores before closing.
        """

        self._ensure_process()
        pool = await self.get_pool(name)
        active: list[Any]
        if await pool._lease.control_enabled():
            active = await pool._lease.control.holdings(limit=None)
        else:
            active = await pool._coordination.active(name)
        if active:
            raise BadState(
                f"pool {name!r} still has {len(active)} active lease(s); "
                "release or revoke them before deleting"
            )
        counts = await pool.counts()
        total = sum(counts.values())
        if total and not force:
            raise BadState(
                f"pool {name!r} still contains {total} resource(s); "
                "pass force to delete it"
            )
        if force:
            await pool.storage.flush(name)
            await pool._coordination.flush(name)
        await pool._binding.forget()
        await pool.close()
        self._pools.pop(name, None)
        self.audit.record(
            operator=operator,
            action="delete_pool",
            pool=name,
            detail={"removed": total, "forced": force},
        )
        pool.bus.publish(
            "pool_deleted", name, data={"removed": total, "forced": force}
        )
        return {"pool": name, "removed": total, "forced": force}

    # -- runtimes ----------------------------------------------------------

    @property
    def started(self) -> bool:
        """Whether ``start()`` has been called and ``close()`` has not."""

        return self._running

    async def start(self) -> None:
        self._ensure_process()
        if self._running:
            return
        self._running = True
        self._ever_started = True
        await self.bus.start()
        for pool in self._pools.values():
            await pool.start()
        if self.bundle_mode == "two_phase" or self.bundle_fairness is not None:
            self._bundle_gc_task = asyncio.create_task(
                self._bundle_service.gc_loop()
            )

    async def close(self) -> None:
        self._ensure_process()
        self._running = False
        try:
            task, self._bundle_gc_task = self._bundle_gc_task, None
            if task is not None:
                task.cancel()
                with contextlib.suppress(BaseException):
                    await task
            for pool in self._pools.values():
                await pool.close()
            self._bundles.clear()
            await self.bus.stop()
            self.audit.close()
            if self._owns_idempotency:
                close = getattr(self.idempotency, "aclose", None)
                if close is not None:
                    await close()
        finally:
            self._isolation.release_all()

    async def __aenter__(self) -> Purser:
        await self.start()
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.close()
