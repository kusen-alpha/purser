"""Purser-shaped facades for the same-host scheduler process.

``ProcessPurser`` presents the same calling convention as the other facades —
synchronous management calls, asynchronous pool data plane, async
``start``/``close`` — while the kernel lives in a child process owned by
:class:`~purser.local.LocalScheduler` (or reached through an existing
:class:`~purser.local.protocol.SchedulerAddress` in attach mode).
``SyncProcessPurser`` is its blocking twin: sync workers get a blocking pool
from ``ensure_pool``/``get_pool`` and call ``pool.lease(...)`` directly.

The data-plane objects are :class:`~purser.remote.RemotePool` /
:class:`~purser.remote.SyncRemotePool` wrappers, so the scheduler process
stays the single authority for slots.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import os
import threading
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from typing import Any, TypeVar, cast, overload

from purser.adapter_spec import AdapterSpec, load_adapter
from purser.adapters import ResourceAdapter, default_resource_types
from purser.core.resource import Resource, ResourceT
from purser.errors import BadConfig, IsolationConflict, PoolExists, PoolNotFound
from purser.isolation import PICKLE_MESSAGE
from purser.local.client import LocalSchedulerClient, resolve_address
from purser.local.errors import SchedulerUnavailable
from purser.local.protocol import ENV_VAR, SchedulerAddress
from purser.local.scheduler import LocalScheduler
from purser.protocols import MISSING
from purser.remote import RemotePool, SyncRemotePool

_T = TypeVar("_T")
_W = TypeVar("_W", bound="ProcessPurser | SyncProcessPurser")

__all__ = ["ProcessPurser", "SyncProcessPurser"]

_ATTACH_IGNORED = (
    "start_method",
    "startup_timeout",
    "close_timeout",
    "default_adapters",
)


def _attach_conflicts(owned_args: Mapping[str, Any]) -> list[str]:
    return [
        name
        for name, value in owned_args.items()
        if name not in _ATTACH_IGNORED
        and (
            (name in ("storage", "coordination") and value != "memory")
            or (
                name not in ("storage", "coordination")
                and value not in (None, ())
            )
        )
    ]


def _resolve_resource_types(
    default_adapters: str,
    adapters: Iterable[Any],
    explicit: Mapping[str, type[Resource]] | None,
) -> dict[str, type[Resource]]:
    resolved: dict[str, type[Resource]] = dict(
        default_resource_types(default_adapters)
    )
    for adapter in adapters:
        resolved[adapter.kind] = adapter.resource_class
    for kind, cls in (explicit or {}).items():
        bound = resolved.get(kind)
        if bound is not None and bound is not cls:
            raise BadConfig(
                f"resource_types[{kind!r}] says {cls.__name__}, but a "
                f"registered adapter binds that kind to {bound.__name__}"
            )
        resolved[kind] = cls
    return resolved


def _register_remote_adapter(
    client: LocalSchedulerClient,
    resource_types: dict[str, type[Resource]],
    adapter: Any,
) -> None:
    spec = _as_spec(adapter)
    client.register_adapter(spec)
    if isinstance(adapter, ResourceAdapter) or (
        isinstance(adapter, type) and issubclass(adapter, ResourceAdapter)
    ):
        bound: Any = adapter
    else:
        bound = load_adapter(spec)
    resource_types[bound.kind] = bound.resource_class
    client.register_resource_type(bound.kind, bound.resource_class)


def _require_zero_arg(adapter: Any) -> type:
    cls = type(adapter)
    signature = inspect.signature(cls.__init__)
    required = [
        name
        for name, param in signature.parameters.items()
        if name != "self"
        and param.default is param.empty
        and param.kind
        in (param.POSITIONAL_ONLY, param.POSITIONAL_OR_KEYWORD, param.KEYWORD_ONLY)
    ]
    if required:
        raise BadConfig(
            f"adapter {cls.__qualname__} needs constructor arguments "
            f"({', '.join(required)}) and cannot be registered remotely; "
            "pass AdapterSpec.of(cls, **kwargs) instead"
        )
    return cls


def _as_spec(target: Any) -> AdapterSpec:
    if isinstance(target, AdapterSpec):
        return target
    if isinstance(target, Mapping):
        path = target.get("path")
        if not isinstance(path, str) or not path:
            raise BadConfig("adapter spec requires a 'path' string")
        kwargs = target.get("kwargs")
        if kwargs is None:
            kwargs = {}
        if not isinstance(kwargs, Mapping):
            raise BadConfig("adapter spec 'kwargs' must be an object")
        return AdapterSpec(path, dict(kwargs))
    factory_spec = getattr(target, "factory_spec", None)
    if callable(factory_spec):
        spec = factory_spec()
        if not isinstance(spec, AdapterSpec):
            raise BadConfig("factory_spec() must return an AdapterSpec")
        return spec
    if isinstance(target, type):
        return AdapterSpec.of(target)
    return AdapterSpec.of(_require_zero_arg(target))


# -- process-cached worker handles ----------------------------------------

logger = logging.getLogger("purser")

_WORKER_LOCK = threading.Lock()
_WORKER_INSTANCES: dict[
    tuple[int, type, SchedulerAddress, tuple[tuple[str, type[Resource]], ...]],
    Any,
] = {}
# A long-lived process that talks to rotating scheduler addresses would
# otherwise keep one client (and its sockets) per address forever.
_WORKER_INSTANCE_CAP = 64


def _worker_key(
    cls: type,
    address: SchedulerAddress,
    resource_types: Mapping[str, type[Resource]] | None,
) -> tuple[int, type, SchedulerAddress, tuple[tuple[str, type[Resource]], ...]]:
    # The PID keeps forked children from reusing the parent's connection;
    # the resource-type map keeps differing registrations on separate handles.
    types = tuple(
        sorted((str(kind), impl) for kind, impl in (resource_types or {}).items())
    )
    return (os.getpid(), cls, address, types)


def _worker_handle(
    cls: type[_W],
    address: SchedulerAddress | Mapping[str, Any] | str | None,
    resource_types: Mapping[str, type[Resource]] | None,
) -> _W:
    resolved = resolve_address(address)
    key = _worker_key(cls, resolved, resource_types)
    with _WORKER_LOCK:
        handle = _WORKER_INSTANCES.get(key)
        if handle is not None and not handle.closed:
            return cast(_W, handle)
        _prune_worker_instances_locked()
        handle = cls(address=resolved, resource_types=resource_types)
        _WORKER_INSTANCES[key] = handle
        return handle


def _prune_worker_instances_locked() -> None:
    for key in [key for key, handle in _WORKER_INSTANCES.items() if handle.closed]:
        _WORKER_INSTANCES.pop(key, None)
    while len(_WORKER_INSTANCES) >= _WORKER_INSTANCE_CAP:
        key = next(iter(_WORKER_INSTANCES))
        _WORKER_INSTANCES.pop(key)
        logger.warning(
            "evicting cached worker handle for %s; call close_worker() at "
            "process teardown to close handles explicitly",
            key[2],
        )


def _drop_worker_handles(cls: type[_W]) -> list[_W]:
    pid = os.getpid()
    with _WORKER_LOCK:
        keys = [
            key for key in _WORKER_INSTANCES if key[0] == pid and key[1] is cls
        ]
        return [cast(_W, _WORKER_INSTANCES.pop(key)) for key in keys]


class ProcessPurser:
    """Purser-shaped facade over a local scheduler process.

    Owned mode (default) constructs and starts the scheduler process; attach
    mode takes an existing ``address`` and never shuts it down.  Attached
    instances are picklable (address plus resource types), which makes them
    usable as worker-side handles.  :meth:`worker` caches one attached handle
    per process, so pool tasks need no module globals or initializer.
    """

    def __init__(
        self,
        *,
        address: SchedulerAddress | Mapping[str, Any] | str | None = None,
        storage: str = "memory",
        coordination: str = "memory",
        sqlite_path: str | None = None,
        mysql_url: str | None = None,
        redis_url: str | None = None,
        audit_path: str | None = None,
        secret_key: bytes | None = None,
        authkey: bytes | None = None,
        start_method: str | None = "spawn",
        startup_timeout: float = 30.0,
        close_timeout: float = 30.0,
        adapters: Iterable[Any] = (),
        maintenance_enabled: bool | None = None,
        default_adapters: str = "global",
        resource_types: Mapping[str, type[Resource]] | None = None,
    ) -> None:
        owned_args: dict[str, Any] = {
            "storage": storage,
            "coordination": coordination,
            "sqlite_path": sqlite_path,
            "mysql_url": mysql_url,
            "redis_url": redis_url,
            "audit_path": audit_path,
            "secret_key": secret_key,
            "authkey": authkey,
            "start_method": start_method,
            "startup_timeout": startup_timeout,
            "close_timeout": close_timeout,
            "adapters": tuple(adapters),
            "maintenance_enabled": maintenance_enabled,
            "default_adapters": default_adapters,
        }
        if address is not None:
            # ``storage``/``coordination`` default to "memory"; only explicit
            # non-defaults conflict with attach mode.  Timeouts and
            # ``start_method`` only configure the owned scheduler, so they are
            # ignored here.
            conflicts = _attach_conflicts(owned_args)
            if conflicts:
                raise BadConfig(
                    "attach mode (address=) cannot be combined with scheduler "
                    f"options: {', '.join(sorted(conflicts))}"
                )
            self._address: SchedulerAddress | None = resolve_address(address)
            self._scheduler: LocalScheduler | None = None
            self._resource_types = dict(resource_types or {})
        else:
            resolved_adapters = [
                load_adapter(item) if isinstance(item, AdapterSpec) else item
                for item in adapters
            ]
            owned_args.pop("adapters")
            self._scheduler = LocalScheduler(
                adapters=resolved_adapters,
                **owned_args,
            )
            self._address = None
            self._resource_types = _resolve_resource_types(
                default_adapters, resolved_adapters, resource_types
            )
        self._owned = self._scheduler is not None
        self._client: LocalSchedulerClient | None = None
        self._pools: dict[str, RemotePool[Any]] = {}
        self._started = False
        self._closed = False
        self._env_previous: str | None = None
        self._env_installed = False

    @classmethod
    def attach(
        cls,
        address: SchedulerAddress | Mapping[str, Any] | str | None = None,
        **kwargs: Any,
    ) -> ProcessPurser:
        """Attach to an existing scheduler; ``address`` defaults to the env var."""

        return cls(address=resolve_address(address), **kwargs)

    @classmethod
    def worker(
        cls,
        address: SchedulerAddress | Mapping[str, Any] | str | None = None,
        *,
        resource_types: Mapping[str, type[Resource]] | None = None,
    ) -> ProcessPurser:
        """Return this process's cached attach handle for ``address``.

        One handle (connection plus pool handles) exists per process, address
        and resource-type map: the first caller attaches, later callers reuse
        it.  ``address`` defaults to ``PURSER_LOCAL_SCHEDULER``.  Do not
        ``close()`` a worker handle inside a task; call :meth:`close_worker`
        at process teardown instead.
        """

        return _worker_handle(cls, address, resource_types)

    @classmethod
    async def close_worker(cls) -> None:
        """Close every worker handle this process cached."""

        for handle in _drop_worker_handles(cls):
            await handle.close()

    # -- state ------------------------------------------------------------
    def __getstate__(self) -> Any:
        if self._owned:
            raise IsolationConflict(PICKLE_MESSAGE)
        return {
            "address": self.address.to_dict(),
            "resource_types": dict(self._resource_types),
        }

    def __setstate__(self, state: Mapping[str, Any]) -> None:
        self._address = SchedulerAddress.from_dict(dict(state["address"]))
        self._scheduler = None
        self._owned = False
        self._resource_types = dict(state.get("resource_types") or {})
        self._client = None
        self._pools = {}
        self._started = False
        self._closed = False
        self._env_previous = None
        self._env_installed = False

    @property
    def address(self) -> SchedulerAddress:
        if self._scheduler is not None:
            return self._scheduler.address
        assert self._address is not None
        return self._address

    @property
    def owned(self) -> bool:
        return self._owned

    @property
    def started(self) -> bool:
        return self._started

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def resource_types(self) -> dict[str, type[Resource]]:
        """Kind -> resource class map used to rebuild typed leases on workers."""

        return dict(self._resource_types)

    @property
    def client(self) -> LocalSchedulerClient:
        if self._client is None:
            if self._closed:
                raise SchedulerUnavailable("ProcessPurser is closed")
            # Management calls may run before ``start()`` (pcrawl creates
            # pools synchronously); an owned scheduler starts on first use.
            if self._scheduler is not None and self._scheduler.pid is None:
                self._scheduler.start()
            self._client = LocalSchedulerClient(
                self.address, resource_types=self._resource_types
            )
        return self._client

    # -- environment ------------------------------------------------------
    def install_env(self) -> None:
        """Publish the scheduler address as ``PURSER_LOCAL_SCHEDULER``.

        Spawned children inherit the variable, so ``init_worker()`` can bind
        without the address being passed explicitly.
        """

        if self._closed:
            raise SchedulerUnavailable("ProcessPurser is closed")
        if self._scheduler is not None:
            self._scheduler.install_env()
            return
        if not self._env_installed:
            self._env_previous = os.environ.get(ENV_VAR)
            self._env_installed = True
        os.environ[ENV_VAR] = self.address.to_env()

    def _uninstall_env(self) -> None:
        if self._scheduler is not None:
            self._scheduler._uninstall_env()
            return
        if not self._env_installed:
            return
        self._env_installed = False
        if self._env_previous is None:
            os.environ.pop(ENV_VAR, None)
        else:
            os.environ[ENV_VAR] = self._env_previous

    @contextmanager
    def env(self) -> Iterator[ProcessPurser]:
        """Publish the address for the enclosed block, restoring on exit."""

        self.install_env()
        try:
            yield self
        finally:
            self._uninstall_env()

    # -- adapters ---------------------------------------------------------
    async def register_adapter(self, adapter: Any) -> None:
        """Register an adapter in the scheduler process.

        Only importable descriptions cross the IPC boundary: an
        :class:`~purser.adapter_spec.AdapterSpec`, a raw ``{"path", "kwargs"}``
        mapping, a class with a zero-argument constructor, or a live instance
        whose class is importable and zero-argument constructible.  Adapters
        needing live state belong in ``adapters=`` at construction time.
        """

        def run() -> None:
            _register_remote_adapter(self.client, self._resource_types, adapter)

        await asyncio.to_thread(run)

    # -- pools ------------------------------------------------------------
    @overload
    async def create_pool(
        self,
        name: str,
        kind: type[ResourceAdapter[ResourceT]],
        *,
        config: Any = None,
        profile: Any = None,
        **overrides: Any,
    ) -> RemotePool[ResourceT]: ...

    @overload
    async def create_pool(
        self,
        name: str,
        kind: str,
        *,
        config: Any = None,
        profile: Any = None,
        **overrides: Any,
    ) -> RemotePool[Any]: ...

    async def create_pool(
        self,
        name: str,
        kind: str | type[ResourceAdapter[Any]],
        *,
        config: Any = None,
        profile: Any = None,
        **overrides: Any,
    ) -> RemotePool[Any]:
        kind_name = kind if isinstance(kind, str) else kind._kind

        def run() -> LocalSchedulerClient:
            client = self.client
            if not isinstance(kind, str):
                _register_remote_adapter(client, self._resource_types, kind)
            client.create_pool(
                name, kind_name, config=config, profile=profile, **overrides
            )
            return client

        client = await asyncio.to_thread(run)
        pool = RemotePool(
            client,
            name,
            resource_types=self._resource_types,
            kind=kind_name,
            profile=profile if isinstance(profile, str) else None,
        )
        self._pools[name] = pool
        return pool

    @overload
    async def ensure_pool(
        self,
        name: str,
        kind: type[ResourceAdapter[ResourceT]],
        *,
        config: Any = None,
        profile: Any = None,
        **overrides: Any,
    ) -> RemotePool[ResourceT]: ...

    @overload
    async def ensure_pool(
        self,
        name: str,
        kind: str,
        *,
        config: Any = None,
        profile: Any = None,
        **overrides: Any,
    ) -> RemotePool[Any]: ...

    async def ensure_pool(
        self,
        name: str,
        kind: str | type[ResourceAdapter[Any]],
        *,
        config: Any = None,
        profile: Any = None,
        **overrides: Any,
    ) -> RemotePool[Any]:
        """Return pool ``name``, attaching when the scheduler already owns it."""

        kind_name = kind if isinstance(kind, str) else kind._kind
        existing = self._pools.get(name)
        if existing is not None:
            return existing
        try:
            return await self.create_pool(
                name, kind_name, config=config, profile=profile, **overrides
            )
        except PoolExists:
            # Attach mode frequently reaches a scheduler that already owns the
            # pool; track a handle instead of failing, but the kind must agree.
            client = await asyncio.to_thread(lambda: self.client)
            info = await asyncio.to_thread(client.stats, name)
            if info.get("kind") is not None and info.get("kind") != kind_name:
                raise BadConfig(
                    f"pool {name!r} serves kind {info.get('kind')!r}, "
                    f"not {kind_name!r}"
                ) from None
            pool = RemotePool(
                client,
                name,
                resource_types=self._resource_types,
                kind=info.get("kind"),
                profile=info.get("profile"),
            )
            self._pools[name] = pool
            return pool

    @overload
    async def get_pool(self, name: str, *, default: _T) -> RemotePool[Any] | _T: ...

    @overload
    async def get_pool(self, name: str, *, default: Any = MISSING) -> RemotePool[Any]: ...

    async def get_pool(self, name: str, *, default: Any = MISSING) -> Any:
        """Return a tracked pool, or ``default`` / raise ``PoolNotFound``."""

        existing = self._pools.get(name)
        if existing is not None:
            return existing
        if default is MISSING:
            raise PoolNotFound(
                f"pool {name!r} is not tracked by this ProcessPurser; "
                "pass ensure_pool(name, kind) or default="
            )
        return default

    async def pool(self, name: str) -> RemotePool[Any]:
        """Return a tracked pool; raises ``PoolNotFound`` when not tracked."""

        return await self.get_pool(name)

    @property
    def pools(self) -> Mapping[str, RemotePool[Any]]:
        """Snapshot of locally tracked pool handles; scheduler state may differ."""

        return dict(self._pools)

    async def pool_names(self) -> list[str]:
        """Names registered in the scheduler process (queried over IPC)."""

        names = await asyncio.to_thread(lambda: self.client.pool_names())
        return [str(name) for name in names]

    async def delete_pool(
        self, name: str, *, force: bool = False, operator: str = "system"
    ) -> dict[str, Any]:
        """Delete a pool in the scheduler process and drop the local handle."""

        client = await asyncio.to_thread(lambda: self.client)
        result = await asyncio.to_thread(
            client.delete_pool, name, force=force, operator=operator
        )
        self._pools.pop(name, None)
        return dict(result)

    # -- lifecycle --------------------------------------------------------
    async def start(self) -> None:
        if self._closed:
            raise BadConfig("ProcessPurser is closed")
        if self._started:
            return
        if self._scheduler is not None and not self._scheduler.alive:
            await asyncio.to_thread(self._scheduler.start)
        await asyncio.to_thread(self.client.health)
        self._started = True

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._started = False
        for pool in self._pools.values():
            await pool.aclose()
        self._pools.clear()
        client, self._client = self._client, None
        if client is not None:
            client.close()
        if self._scheduler is not None:
            await asyncio.to_thread(self._scheduler.close)
        self._uninstall_env()

    async def __aenter__(self) -> ProcessPurser:
        await self.start()
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.close()

    def __repr__(self) -> str:
        mode = "owned" if self._owned else "attached"
        return f"ProcessPurser({mode}, address={self.address.address!r})"


class SyncProcessPurser:
    """Blocking twin of :class:`ProcessPurser`.

    Owned mode (default) constructs and starts the scheduler process; attach
    mode takes an existing ``address`` and never shuts it down.  Pools are
    :class:`~purser.remote.SyncRemotePool` objects, so a worker without an
    event loop calls ``pool.lease(...)`` directly.  Attached instances are
    picklable (address plus resource types).  :meth:`worker` caches one
    attached handle per process, so pool tasks need no module globals or
    initializer.
    """

    def __init__(
        self,
        *,
        address: SchedulerAddress | Mapping[str, Any] | str | None = None,
        storage: str = "memory",
        coordination: str = "memory",
        sqlite_path: str | None = None,
        mysql_url: str | None = None,
        redis_url: str | None = None,
        audit_path: str | None = None,
        secret_key: bytes | None = None,
        authkey: bytes | None = None,
        start_method: str | None = "spawn",
        startup_timeout: float = 30.0,
        close_timeout: float = 30.0,
        adapters: Iterable[Any] = (),
        maintenance_enabled: bool | None = None,
        default_adapters: str = "global",
        resource_types: Mapping[str, type[Resource]] | None = None,
    ) -> None:
        owned_args: dict[str, Any] = {
            "storage": storage,
            "coordination": coordination,
            "sqlite_path": sqlite_path,
            "mysql_url": mysql_url,
            "redis_url": redis_url,
            "audit_path": audit_path,
            "secret_key": secret_key,
            "authkey": authkey,
            "start_method": start_method,
            "startup_timeout": startup_timeout,
            "close_timeout": close_timeout,
            "adapters": tuple(adapters),
            "maintenance_enabled": maintenance_enabled,
            "default_adapters": default_adapters,
        }
        if address is not None:
            conflicts = _attach_conflicts(owned_args)
            if conflicts:
                raise BadConfig(
                    "attach mode (address=) cannot be combined with scheduler "
                    f"options: {', '.join(sorted(conflicts))}"
                )
            self._address: SchedulerAddress | None = resolve_address(address)
            self._scheduler: LocalScheduler | None = None
            self._resource_types = dict(resource_types or {})
        else:
            resolved_adapters = [
                load_adapter(item) if isinstance(item, AdapterSpec) else item
                for item in adapters
            ]
            owned_args.pop("adapters")
            self._scheduler = LocalScheduler(
                adapters=resolved_adapters,
                **owned_args,
            )
            self._address = None
            self._resource_types = _resolve_resource_types(
                default_adapters, resolved_adapters, resource_types
            )
        self._owned = self._scheduler is not None
        self._client: LocalSchedulerClient | None = None
        self._pools: dict[str, SyncRemotePool[Any]] = {}
        self._started = False
        self._closed = False
        self._env_previous: str | None = None
        self._env_installed = False

    @classmethod
    def attach(
        cls,
        address: SchedulerAddress | Mapping[str, Any] | str | None = None,
        **kwargs: Any,
    ) -> SyncProcessPurser:
        """Attach to an existing scheduler; ``address`` defaults to the env var."""

        return cls(address=resolve_address(address), **kwargs)

    @classmethod
    def worker(
        cls,
        address: SchedulerAddress | Mapping[str, Any] | str | None = None,
        *,
        resource_types: Mapping[str, type[Resource]] | None = None,
    ) -> SyncProcessPurser:
        """Return this process's cached attach handle for ``address``.

        One handle (connection plus pool handles) exists per process, address
        and resource-type map: the first caller attaches, later callers reuse
        it.  ``address`` defaults to ``PURSER_LOCAL_SCHEDULER``.  Do not
        ``close()`` a worker handle inside a task; call :meth:`close_worker`
        at process teardown instead.
        """

        return _worker_handle(cls, address, resource_types)

    @classmethod
    def close_worker(cls) -> None:
        """Close every worker handle this process cached."""

        for handle in _drop_worker_handles(cls):
            handle.close()

    # -- state ------------------------------------------------------------
    def __getstate__(self) -> Any:
        if self._owned:
            raise IsolationConflict(PICKLE_MESSAGE)
        return {
            "address": self.address.to_dict(),
            "resource_types": dict(self._resource_types),
        }

    def __setstate__(self, state: Mapping[str, Any]) -> None:
        self._address = SchedulerAddress.from_dict(dict(state["address"]))
        self._scheduler = None
        self._owned = False
        self._resource_types = dict(state.get("resource_types") or {})
        self._client = None
        self._pools = {}
        self._started = False
        self._closed = False
        self._env_previous = None
        self._env_installed = False

    @property
    def address(self) -> SchedulerAddress:
        if self._scheduler is not None:
            return self._scheduler.address
        assert self._address is not None
        return self._address

    @property
    def owned(self) -> bool:
        return self._owned

    @property
    def started(self) -> bool:
        return self._started

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def resource_types(self) -> dict[str, type[Resource]]:
        """Kind -> resource class map used to rebuild typed leases on workers."""

        return dict(self._resource_types)

    @property
    def pools(self) -> Mapping[str, SyncRemotePool[Any]]:
        """Snapshot of locally tracked pool handles; scheduler state may differ."""

        return dict(self._pools)

    @property
    def client(self) -> LocalSchedulerClient:
        if self._client is None:
            if self._closed:
                raise SchedulerUnavailable("SyncProcessPurser is closed")
            if self._scheduler is not None and self._scheduler.pid is None:
                self._scheduler.start()
            self._client = LocalSchedulerClient(
                self.address, resource_types=self._resource_types
            )
        return self._client

    # -- environment ------------------------------------------------------
    def install_env(self) -> None:
        """Publish the scheduler address as ``PURSER_LOCAL_SCHEDULER``."""

        if self._closed:
            raise SchedulerUnavailable("SyncProcessPurser is closed")
        if self._scheduler is not None:
            self._scheduler.install_env()
            return
        if not self._env_installed:
            self._env_previous = os.environ.get(ENV_VAR)
            self._env_installed = True
        os.environ[ENV_VAR] = self.address.to_env()

    def _uninstall_env(self) -> None:
        if self._scheduler is not None:
            self._scheduler._uninstall_env()
            return
        if not self._env_installed:
            return
        self._env_installed = False
        if self._env_previous is None:
            os.environ.pop(ENV_VAR, None)
        else:
            os.environ[ENV_VAR] = self._env_previous

    @contextmanager
    def env(self) -> Iterator[SyncProcessPurser]:
        """Publish the address for the enclosed block, restoring on exit."""

        self.install_env()
        try:
            yield self
        finally:
            self._uninstall_env()

    # -- adapters ---------------------------------------------------------
    def register_adapter(self, adapter: Any) -> None:
        """Register an adapter in the scheduler process."""

        _register_remote_adapter(self.client, self._resource_types, adapter)

    # -- pools ------------------------------------------------------------
    @overload
    def create_pool(
        self,
        name: str,
        kind: type[ResourceAdapter[ResourceT]],
        *,
        config: Any = None,
        profile: Any = None,
        **overrides: Any,
    ) -> SyncRemotePool[ResourceT]: ...

    @overload
    def create_pool(
        self,
        name: str,
        kind: str,
        *,
        config: Any = None,
        profile: Any = None,
        **overrides: Any,
    ) -> SyncRemotePool[Any]: ...

    def create_pool(
        self,
        name: str,
        kind: str | type[ResourceAdapter[Any]],
        *,
        config: Any = None,
        profile: Any = None,
        **overrides: Any,
    ) -> SyncRemotePool[Any]:
        kind_name = kind if isinstance(kind, str) else kind._kind
        if not isinstance(kind, str):
            _register_remote_adapter(self.client, self._resource_types, kind)
        self.client.create_pool(
            name, kind_name, config=config, profile=profile, **overrides
        )
        pool = SyncRemotePool(
            self.client,
            name,
            resource_types=self._resource_types,
            kind=kind_name,
            profile=profile if isinstance(profile, str) else None,
        )
        self._pools[name] = pool
        return pool

    @overload
    def ensure_pool(
        self,
        name: str,
        kind: type[ResourceAdapter[ResourceT]],
        *,
        config: Any = None,
        profile: Any = None,
        **overrides: Any,
    ) -> SyncRemotePool[ResourceT]: ...

    @overload
    def ensure_pool(
        self,
        name: str,
        kind: str,
        *,
        config: Any = None,
        profile: Any = None,
        **overrides: Any,
    ) -> SyncRemotePool[Any]: ...

    def ensure_pool(
        self,
        name: str,
        kind: str | type[ResourceAdapter[Any]],
        *,
        config: Any = None,
        profile: Any = None,
        **overrides: Any,
    ) -> SyncRemotePool[Any]:
        """Return pool ``name``, attaching when the scheduler already owns it."""

        kind_name = kind if isinstance(kind, str) else kind._kind
        existing = self._pools.get(name)
        if existing is not None:
            return existing
        if not isinstance(kind, str):
            _register_remote_adapter(self.client, self._resource_types, kind)
        try:
            return self.create_pool(
                name, kind_name, config=config, profile=profile, **overrides
            )
        except PoolExists:
            info = self.client.stats(name)
            if info.get("kind") is not None and info.get("kind") != kind_name:
                raise BadConfig(
                    f"pool {name!r} serves kind {info.get('kind')!r}, "
                    f"not {kind_name!r}"
                ) from None
            pool = SyncRemotePool(
                self.client,
                name,
                resource_types=self._resource_types,
                kind=info.get("kind"),
                profile=info.get("profile"),
            )
            self._pools[name] = pool
            return pool

    @overload
    def get_pool(self, name: str, *, default: _T) -> SyncRemotePool[Any] | _T: ...

    @overload
    def get_pool(
        self, name: str, *, default: Any = MISSING
    ) -> SyncRemotePool[Any]: ...

    def get_pool(self, name: str, *, default: Any = MISSING) -> Any:
        """Return a tracked pool, or ``default`` / raise ``PoolNotFound``."""

        existing = self._pools.get(name)
        if existing is not None:
            return existing
        if default is MISSING:
            raise PoolNotFound(
                f"pool {name!r} is not tracked by this SyncProcessPurser; "
                "pass ensure_pool(name, kind) or default="
            )
        return default

    def pool(self, name: str) -> SyncRemotePool[Any]:
        """Return a tracked pool; raises ``PoolNotFound`` when not tracked."""

        return self.get_pool(name)

    def pool_names(self) -> list[str]:
        """Names registered in the scheduler process (queried over IPC)."""

        return [str(name) for name in self.client.pool_names()]

    def delete_pool(
        self, name: str, *, force: bool = False, operator: str = "system"
    ) -> dict[str, Any]:
        """Delete a pool in the scheduler process and drop the local handle."""

        result = self.client.delete_pool(name, force=force, operator=operator)
        self._pools.pop(name, None)
        return dict(result)

    # -- lifecycle --------------------------------------------------------
    def start(self) -> None:
        if self._closed:
            raise BadConfig("SyncProcessPurser is closed")
        if self._started:
            return
        if self._scheduler is not None and not self._scheduler.alive:
            self._scheduler.start()
        self.client.health()
        self._started = True

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._started = False
        for pool in self._pools.values():
            pool.close()
        self._pools.clear()
        client, self._client = self._client, None
        if client is not None:
            client.close()
        if self._scheduler is not None:
            self._scheduler.close()
        self._uninstall_env()

    def __enter__(self) -> SyncProcessPurser:
        self.start()
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def __repr__(self) -> str:
        mode = "owned" if self._owned else "attached"
        return f"SyncProcessPurser({mode}, address={self.address.address!r})"
