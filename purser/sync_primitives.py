"""Thread-facing proxy objects shared by the synchronous facade.

:class:`SyncLease`, :class:`SyncBatchLease`, :class:`SyncResourceIterator`,
:class:`SyncSubscription` and the internal callback / loop proxies translate
loop-owned objects for callers on other threads.  They only call back into the
owning :class:`~purser.sync.SyncPurser` and never import the pool wrapper or the
facade at runtime.
"""

from __future__ import annotations

import contextlib
import copy
import inspect
import logging
import threading
from collections.abc import AsyncGenerator, Callable, Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Generic, TypeVar, cast

from purser.core.resource import Lease, ResourceT, UsageOutcome
from purser.facade import coerce_usage_outcome

if TYPE_CHECKING:
    from purser.sync import SyncPurser
    from purser.sync_pool import SyncPool

logger = logging.getLogger("purser.sync")

T = TypeVar("T")

# Marks the payload/resource of a proxy whose snapshot is taken on first read.
_UNSNAPSHOTTED: Any = object()


class SyncLease(Generic[ResourceT]):
    """Thread-safe view of an authoritative :class:`~purser.core.resource.Lease`.

    ``token`` and the other identity fields are read-only.  ``used`` and
    ``outcome`` are written through to the kernel object on the loop thread;
    ``expires_at`` / ``heartbeat_at`` reflect heartbeat renewals instead of a
    stale copy.  Resource and payload are snapshotted on first access, so a
    caller that never reads them pays no deep copy.
    """

    __slots__ = ("_owner", "_sync_pool", "_lease", "_payload", "_resource", "_released")

    _owner: SyncPurser
    _sync_pool: SyncPool[Any]
    _lease: Lease[ResourceT]
    _payload: Any
    _resource: Any
    _released: bool

    def __init__(
        self,
        owner: SyncPurser,
        sync_pool: SyncPool[Any],
        lease: Lease[ResourceT],
        payload: Any = _UNSNAPSHOTTED,
        resource: Any = _UNSNAPSHOTTED,
    ) -> None:
        object.__setattr__(self, "_owner", owner)
        object.__setattr__(self, "_sync_pool", sync_pool)
        object.__setattr__(self, "_lease", lease)
        object.__setattr__(self, "_payload", payload)
        object.__setattr__(self, "_resource", resource)
        object.__setattr__(self, "_released", False)

    # -- live authoritative fields ---------------------------------------
    @property
    def token(self) -> str:
        return self._lease.token

    @property
    def pool(self) -> str:
        return self._lease.pool

    @property
    def rid(self) -> str:
        return self._lease.rid

    @property
    def consumer(self) -> str | None:
        return self._lease.consumer

    @property
    def slots(self) -> int:
        return self._lease.slots

    @property
    def started_at(self) -> float:
        return self._lease.started_at

    @property
    def expires_at(self) -> float:
        return self._lease.expires_at

    @property
    def heartbeat_at(self) -> float:
        return self._lease.heartbeat_at

    @property
    def priority(self) -> int:
        return self._lease.priority

    @property
    def use_limit(self) -> int | None:
        return self._lease.use_limit

    @property
    def used(self) -> int:
        return self._lease.used

    @used.setter
    def used(self, value: int) -> None:
        self._write("used", value)

    @property
    def trace_id(self) -> str | None:
        return self._lease.trace_id

    @property
    def outcome(self) -> UsageOutcome:
        return self._lease.outcome

    @outcome.setter
    def outcome(self, value: UsageOutcome | str) -> None:
        self._write("outcome", value)

    @property
    def target(self) -> str | None:
        return self._lease.target

    @target.setter
    def target(self, value: str | None) -> None:
        self._write("target", value)

    @property
    def tracked(self) -> bool:
        return self._lease.tracked

    # -- snapshots --------------------------------------------------------
    @property
    def payload(self) -> dict[str, Any] | None:
        value = self._payload
        if value is _UNSNAPSHOTTED:
            value = copy.deepcopy(self._lease.payload)
            self._payload = value
        return cast("dict[str, Any] | None", value)

    @payload.setter
    def payload(self, value: dict[str, Any] | None) -> None:
        if self._released:
            raise RuntimeError("lease has already been released")
        self._payload = copy.deepcopy(value)

    @property
    def resource(self) -> ResourceT:
        value = self._resource
        if value is _UNSNAPSHOTTED:
            value = copy.deepcopy(self._lease.resource)
            self._resource = value
        return cast("ResourceT", value)

    # -- helpers ----------------------------------------------------------
    @property
    def released(self) -> bool:
        return self._released

    def expired(self, now: float | None = None) -> bool:
        return self._lease._expired(now)

    def renew(self, *, used: int | None = None) -> float:
        """Extend this lease through its pool and return ``expires_at``."""

        return self._sync_pool.renew(self, used=used)

    def mark_used(self, n: int = 1) -> int:
        """Count ``n`` uses on the authoritative lease (on its loop thread)."""

        if self._released:
            raise RuntimeError("lease has already been released")
        return int(self._owner._call_sync(lambda: self._lease._count_use(n)))

    def release(
        self,
        *,
        outcome: UsageOutcome | str | None = None,
        used: int | None = None,
        latency_ms: float | None = None,
    ) -> bool:
        """Return this lease through its pool with optional feedback."""

        return self._sync_pool.release(
            self, outcome=outcome, used=used, latency_ms=latency_ms
        )

    def ban(self, *, reason: str) -> bool:
        """Report BANNED usage and retire the resource in one step."""

        return self._sync_pool.ban(self, reason=reason)

    def _write(self, name: str, value: Any) -> None:
        if self._released:
            raise RuntimeError("lease has already been released")
        self._owner._call_sync(lambda: setattr(self._lease, name, value))

    def _mark_released(self) -> None:
        object.__setattr__(self, "_released", True)

    def __repr__(self) -> str:
        return (
            f"SyncLease(token={self.token[:8]!r}, pool={self.pool!r}, "
            f"rid={self.rid!r}, slots={self.slots})"
        )


class SyncBatchLease(Generic[ResourceT]):
    """Sync counterpart of ``BatchLease``; release does not need the raw pool."""

    def __init__(
        self,
        owner: SyncPurser,
        pool: SyncPool[Any],
        leases: list[SyncLease[ResourceT]],
    ) -> None:
        self._owner = owner
        self._pool = pool
        self._leases = leases

    @property
    def leases(self) -> list[SyncLease[ResourceT]]:
        return list(self._leases)

    def __len__(self) -> int:
        return len(self._leases)

    def __iter__(self) -> Iterator[SyncLease[ResourceT]]:
        return iter(self._leases)

    def release_all(self, outcome: UsageOutcome | str = UsageOutcome.OK) -> None:
        outcome = coerce_usage_outcome(outcome) or UsageOutcome.OK
        first_error: BaseException | None = None
        remaining: list[SyncLease[ResourceT]] = []
        for lease in self._leases:
            try:
                self._pool.release(lease, outcome=outcome)
            except BaseException as exc:
                if first_error is None:
                    first_error = exc
                remaining.append(lease)
        self._leases = remaining
        if first_error is not None:
            raise first_error

    def __enter__(self) -> SyncBatchLease[ResourceT]:
        return self

    def __exit__(self, *exc: Any) -> None:
        self.release_all()


class SyncResourceIterator(Generic[ResourceT]):
    """Lazy synchronous iterator over ``ResourcePool.iter_resources``."""

    def __init__(
        self, owner: SyncPurser, agen: AsyncGenerator[ResourceT, None]
    ) -> None:
        self._owner = owner
        self._agen = agen
        self._lock = threading.Lock()
        self._closed = False

    def __iter__(self) -> SyncResourceIterator[ResourceT]:
        return self

    def __next__(self) -> ResourceT:
        with self._lock:
            if self._closed:
                raise StopIteration

            async def step() -> ResourceT:
                try:
                    resource = await self._agen.__anext__()
                except StopAsyncIteration:
                    raise
                return self._owner._snapshot(resource)

            try:
                return self._owner._submit(step)
            except StopAsyncIteration:
                self._closed = True
                raise StopIteration from None

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            if self._owner.closed:
                return
            self._owner._submit(self._agen.aclose)

    def __enter__(self) -> SyncResourceIterator[ResourceT]:
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def __del__(self) -> None:
        if not self._closed:
            # The owner may already be gone during interpreter shutdown.
            with contextlib.suppress(Exception):
                self.close()


class SyncSubscription:
    """Unsubscribe handle returned by :meth:`SyncPurser.subscribe`."""

    def __init__(self, owner: SyncPurser, unsubscribe: Callable[[], None]) -> None:
        self._owner = owner
        self._unsubscribe = unsubscribe
        self._closed = False
        self._lock = threading.Lock()

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
        if not self._owner.closed:
            with contextlib.suppress(Exception):
                self._owner._call_sync(self._unsubscribe)

    def __enter__(self) -> SyncSubscription:
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()


class _CallbackContext:
    def __init__(self) -> None:
        self._local = threading.local()

    @property
    def active(self) -> bool:
        return bool(getattr(self._local, "active", False))

    @contextmanager
    def mark(self) -> Iterator[None]:
        previous = getattr(self._local, "active", False)
        self._local.active = True
        try:
            yield
        finally:
            self._local.active = previous


class _LoopProxy:
    """Forward attribute access on a loop-owned public object."""

    def __init__(
        self,
        owner: SyncPurser,
        target: Any,
        *,
        copy_results: bool = True,
        copy_inputs: bool = True,
    ) -> None:
        self._owner = owner
        self._target = target
        self._copy_results = copy_results
        self._copy_inputs = copy_inputs

    def _result(self, value: Any) -> Any:
        return self._owner._snapshot(value) if self._copy_results else value

    def _isolate(self, args: tuple[Any, ...], kwargs: dict[str, Any]) -> tuple[Any, Any]:
        if not self._copy_inputs:
            return args, kwargs
        return copy.deepcopy(args), copy.deepcopy(kwargs)

    def __getattr__(self, name: str) -> Any:
        if name.startswith("__") or name in ("_owner", "_target", "_copy_results", "_copy_inputs"):
            raise AttributeError(name)
        member = self._owner._call_sync(lambda: getattr(self._target, name))
        if not callable(member):
            return self._owner._call_sync(lambda: self._result(member))
        # Methods are resolved once and cached on the instance; only live
        # values and properties keep costing a kernel round-trip per read.
        if inspect.iscoroutinefunction(member):

            def async_method(*args: Any, **kwargs: Any) -> Any:
                call_args, call_kwargs = self._isolate(args, kwargs)

                def factory() -> Any:
                    return member(*call_args, **call_kwargs)

                async def run() -> Any:
                    return self._result(await factory())

                return self._owner._submit(run)

            setattr(self, name, async_method)
            return async_method

        def sync_method(*args: Any, **kwargs: Any) -> Any:
            call_args, call_kwargs = self._isolate(args, kwargs)
            return self._owner._call_sync(
                lambda: self._result(member(*call_args, **call_kwargs))
            )

        setattr(self, name, sync_method)
        return sync_method

    def __repr__(self) -> str:
        return f"<SyncProxy {type(self._target).__name__}>"
