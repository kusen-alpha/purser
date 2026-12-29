"""Async facade over the thread-owned kernel (:class:`~purser.sync.SyncPurser`).

``ThreadPurser`` keeps the caller syntax of every unprefixed facade: management
calls, pool operations and lease lifecycle methods are all awaitable.  The
kernel itself runs in ``SyncPurser``'s dedicated event-loop thread.  Multiple
caller threads and event loops can share one ``ThreadPurser``; every call is
marshalled to the kernel thread, so no loop-bound object leaks out.
"""

from __future__ import annotations

import asyncio
import contextvars
import functools
import os
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from typing import Any, Generic, Literal, TypeVar, cast, overload

from purser.adapters.base import ResourceAdapter
from purser.core.resource import Lease, ResourceT, UsageOutcome
from purser.errors import BadConfig, IsolationConflict
from purser.isolation import PICKLE_MESSAGE
from purser.protocols import MISSING
from purser.sync import SyncLease, SyncPool, SyncPurser
from purser.sync_primitives import SyncBatchLease

_T = TypeVar("_T")
_R = TypeVar("_R")

# Waiting acquires/releases can block for a long time; they get their own
# executor so lease waits never starve the caller loop's default pool.
_EXECUTOR = ThreadPoolExecutor(
    max_workers=max(32, (os.cpu_count() or 1) * 4),
    thread_name_prefix="purser-thread",
)

__all__ = [
    "SyncThreadPurser",
    "ThreadBatchLease",
    "ThreadLease",
    "ThreadPool",
    "ThreadPurser",
]


async def _run_blocking(fn: Callable[..., _R], /, *args: Any, **kwargs: Any) -> _R:
    ctx = contextvars.copy_context()
    call = functools.partial(ctx.run, fn, *args, **kwargs)
    return cast(_R, await asyncio.get_running_loop().run_in_executor(_EXECUTOR, call))


class _ThreadPoolAdmin:
    """Operator namespace over the loop-owned ``SyncPool.admin``."""

    def __init__(self, pool: ThreadPool[Any]) -> None:
        self._pool = pool

    async def ban(self, rid: str, *, reason: str, operator: str = "system") -> None:
        """Ban one resource after a hard failure or operator decision."""

        await _run_blocking(
            self._pool._pool.admin.ban, rid, reason=reason, operator=operator
        )

    async def unban(
        self,
        rid: str,
        *,
        reason: str | None = None,
        operator: str = "system",
        **kwargs: Any,
    ) -> Any:
        """Lift a ban; ``reason`` is only forwarded when supplied."""

        if reason is not None:
            kwargs["reason"] = reason
        return await _run_blocking(
            self._pool._pool.admin.unban,
            rid,
            operator=operator,
            **kwargs,
        )


class ThreadLease(SyncLease[ResourceT]):
    """Awaitable lease view over a ``SyncLease`` from the kernel thread."""

    __slots__ = ()

    @classmethod
    def _from_sync(cls, lease: SyncLease[ResourceT]) -> ThreadLease[ResourceT]:
        return cls(
            lease._owner,
            lease._sync_pool,
            lease._lease,
            lease._payload,
            lease._resource,
        )

    async def expired(self, now: float | None = None) -> bool:  # type: ignore[override]
        return await _run_blocking(super().expired, now)

    async def renew(self, *, used: int | None = None) -> float:  # type: ignore[override]
        return await _run_blocking(super().renew, used=used)

    async def mark_used(self, n: int = 1) -> int:  # type: ignore[override]
        return await _run_blocking(super().mark_used, n)

    async def release(  # type: ignore[override]
        self,
        *,
        outcome: Any = None,
        used: int | None = None,
        latency_ms: float | None = None,
    ) -> bool:
        return await _run_blocking(
            super().release,
            outcome=outcome,
            used=used,
            latency_ms=latency_ms,
        )

    async def ban(self, *, reason: str) -> bool:  # type: ignore[override]
        return await _run_blocking(super().ban, reason=reason)


class ThreadBatchLease(Generic[ResourceT]):
    """Awaitable view of a :class:`~purser.sync_primitives.SyncBatchLease`."""

    def __init__(self, batch: SyncBatchLease[ResourceT]) -> None:
        self._batch = batch

    @property
    def leases(self) -> list[ThreadLease[ResourceT]]:
        return [ThreadLease._from_sync(lease) for lease in self._batch.leases]

    def __len__(self) -> int:
        return len(self._batch)

    def __iter__(self) -> Iterator[ThreadLease[ResourceT]]:
        return iter(self.leases)

    async def release_all(self, outcome: UsageOutcome | str = UsageOutcome.OK) -> None:
        await _run_blocking(self._batch.release_all, outcome)


class ThreadPool(Generic[ResourceT]):
    """Async, awaitable view of a :class:`~purser.sync.SyncPool`."""

    def __init__(self, pool: SyncPool[ResourceT]) -> None:
        self._pool = pool
        self.admin = _ThreadPoolAdmin(self)

    def __getstate__(self) -> Any:
        raise IsolationConflict(PICKLE_MESSAGE)

    @property
    def name(self) -> str:
        """Pool name as registered with the owning ``SyncPurser``."""

        return str(self._pool.name)

    @property
    def kind(self) -> str:
        """Adapter/resource kind this pool stores."""

        return str(self._pool.kind)

    @property
    def profile(self) -> str | None:
        """Optional profile name shared by this pool's resources."""

        value = self._pool.profile
        return None if value is None else str(value)

    async def upsert(self, records: Any, **kwargs: Any) -> Any:
        """Bulk import dict specs or Resources with dedup and optional validation."""

        return await _run_blocking(self._pool.upsert, records, **kwargs)

    async def generate(self, specs: Any, **kwargs: Any) -> Any:
        """Build resources from adapter specs and import them with validation."""

        return await _run_blocking(self._pool.generate, specs, **kwargs)

    async def stats(self) -> Any:
        """Totals, state counts, open resources and health summary."""

        return await _run_blocking(self._pool.stats)

    async def get(self, rid: str) -> ResourceT | None:
        """Return one resource snapshot, or ``None`` when it does not exist."""

        return await _run_blocking(self._pool.get, rid)

    async def require(self, rid: str) -> ResourceT:
        """Return one resource snapshot or raise ``ResourceNotFound``."""

        return await _run_blocking(self._pool.require, rid)

    async def query(self, **kwargs: Any) -> list[ResourceT]:
        """List resources matching ``states``/``tags``/``search`` filters."""

        return await _run_blocking(self._pool.query, **kwargs)

    async def count_matching(self, **kwargs: Any) -> int:
        """Count resources matching the same filters as :meth:`query`."""

        return await _run_blocking(self._pool.count_matching, **kwargs)

    async def counts(self, *, by_name: bool = False) -> dict[Any, int]:
        """State histogram (or per-state-name counts when ``by_name``)."""

        return await _run_blocking(self._pool.counts, by_name=by_name)

    async def leases(self, rid: str | None = None) -> list[ThreadLease[ResourceT]]:
        """Live leases, optionally restricted to one resource."""

        leases = await _run_blocking(self._pool.leases, rid)
        return [ThreadLease._from_sync(lease) for lease in leases]

    async def lease_by_token(self, token: str) -> ThreadLease[ResourceT] | None:
        """Return one live lease handle, local-first, or ``None``."""

        lease = await _run_blocking(self._pool.lease_by_token, token)
        if lease is None:
            return None
        return ThreadLease._from_sync(lease)

    async def acquire_many(
        self,
        n: int,
        *,
        req: Any = None,
        mode: Literal["atomic", "best_effort"] = "atomic",
        n_min: int | None = None,
        timeout: float | None = None,
    ) -> ThreadBatchLease[ResourceT]:
        """Acquire up to ``n`` leases in one batch."""

        batch = await _run_blocking(
            self._pool.acquire_many,
            n,
            req=req,
            mode=mode,
            n_min=n_min,
            timeout=timeout,
        )
        return ThreadBatchLease(batch)

    async def release_consumer(
        self,
        consumer: str,
        *,
        outcome: UsageOutcome | str = UsageOutcome.OK,
        operator: str = "system",
    ) -> list[Lease[ResourceT]]:
        """Release every live lease held by ``consumer``."""

        return await _run_blocking(
            self._pool.release_consumer,
            consumer,
            outcome=outcome,
            operator=operator,
        )

    async def acquire(self, req: Any = None, **kwargs: Any) -> ThreadLease[ResourceT]:
        """Acquire one lease; the call blocks a worker thread, not the loop."""

        lease = await _run_blocking(self._pool.acquire, req, **kwargs)
        return ThreadLease._from_sync(lease)

    async def release(
        self,
        lease: SyncLease[Any],
        *,
        outcome: Any = None,
        used: int | None = None,
    ) -> bool:
        """Return a lease and optionally report its outcome and usage."""

        return await _run_blocking(
            self._pool.release, lease, outcome=outcome, used=used
        )

    async def renew(
        self, lease: SyncLease[Any], *, used: int | None = None
    ) -> float:
        """Extend one lease and return its new ``expires_at``."""

        return await _run_blocking(self._pool.renew, lease, used=used)

    @asynccontextmanager
    async def lease(
        self, req: Any = None, **kwargs: Any
    ) -> AsyncIterator[ThreadLease[ResourceT]]:
        """Acquire now and always release at block exit."""

        lease = await self.acquire(req, **kwargs)
        try:
            yield lease
        finally:
            await self.release(lease, outcome=lease.outcome, used=lease.used)

    def __repr__(self) -> str:
        return f"ThreadPool({self.name!r}, kind={self.kind!r})"


class ThreadPurser:
    """Purser-shaped facade backed by one ``SyncPurser`` loop thread.

    The kernel is owned by default.  Pass ``sync=`` to attach to an existing
    ``SyncPurser``; in that case ``close()`` leaves the kernel running.
    """

    def __init__(self, *, sync: SyncPurser | None = None, **kwargs: Any) -> None:
        if sync is not None and kwargs:
            raise BadConfig("pass either sync= or SyncPurser kwargs, not both")
        self._sync = sync if sync is not None else SyncThreadPurser(**kwargs)
        self._owned = sync is None
        self._closed = False

    def __getstate__(self) -> Any:
        raise IsolationConflict(PICKLE_MESSAGE)

    @property
    def sync(self) -> SyncPurser:
        return self._sync

    @property
    def owned(self) -> bool:
        return self._owned

    @property
    def started(self) -> bool:
        return bool(self._sync.started)

    @property
    def closed(self) -> bool:
        return self._closed or bool(self._sync.closed)

    async def register_adapter(self, adapter: Any) -> None:
        await _run_blocking(self._sync.register_adapter, adapter)

    @overload
    async def create_pool(
        self,
        name: str,
        kind: type[ResourceAdapter[ResourceT]],
        *,
        config: Any = None,
        profile: Any = None,
        **overrides: Any,
    ) -> ThreadPool[ResourceT]: ...

    @overload
    async def create_pool(
        self,
        name: str,
        kind: str,
        *,
        config: Any = None,
        profile: Any = None,
        **overrides: Any,
    ) -> ThreadPool[Any]: ...

    async def create_pool(
        self,
        name: str,
        kind: str | type[ResourceAdapter[Any]],
        *,
        config: Any = None,
        profile: Any = None,
        **overrides: Any,
    ) -> ThreadPool[Any]:
        pool = await _run_blocking(
            self._sync.create_pool,
            name,
            kind,
            config=config,
            profile=profile,
            **overrides,
        )
        return ThreadPool(pool)

    @overload
    async def ensure_pool(
        self,
        name: str,
        kind: type[ResourceAdapter[ResourceT]],
        *,
        config: Any = None,
        profile: Any = None,
        **overrides: Any,
    ) -> ThreadPool[ResourceT]: ...

    @overload
    async def ensure_pool(
        self,
        name: str,
        kind: str,
        *,
        config: Any = None,
        profile: Any = None,
        **overrides: Any,
    ) -> ThreadPool[Any]: ...

    async def ensure_pool(
        self,
        name: str,
        kind: str | type[ResourceAdapter[Any]],
        *,
        config: Any = None,
        profile: Any = None,
        **overrides: Any,
    ) -> ThreadPool[Any]:
        """Return pool ``name``, creating it with ``kind`` when absent."""

        pool = await _run_blocking(
            self._sync.ensure_pool,
            name,
            kind,
            config=config,
            profile=profile,
            **overrides,
        )
        return ThreadPool(pool)

    @overload
    async def get_pool(self, name: str, *, default: _T) -> ThreadPool[Any] | _T: ...

    @overload
    async def get_pool(self, name: str, *, default: Any = MISSING) -> ThreadPool[Any]: ...

    async def get_pool(self, name: str, *, default: Any = MISSING) -> Any:
        """Return an existing pool, or ``default`` / raise ``PoolNotFound``."""

        result = await _run_blocking(self._sync.get_pool, name, default=default)
        if not isinstance(result, SyncPool):
            return result
        return ThreadPool(result)

    @property
    def pools(self) -> Mapping[str, ThreadPool[Any]]:
        """Snapshot of locally registered pools; later changes are not reflected."""

        return {name: ThreadPool(pool) for name, pool in self._sync.pools.items()}

    async def pool_names(self) -> list[str]:
        return await _run_blocking(self._sync.pool_names)

    async def delete_pool(
        self, name: str, *, force: bool = False, operator: str = "system"
    ) -> dict[str, Any]:
        return await _run_blocking(
            self._sync.delete_pool, name, force=force, operator=operator
        )

    async def start(self) -> None:
        if self.closed:
            raise RuntimeError("ThreadPurser is closed")
        await _run_blocking(self._sync.start)

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._owned:
            await _run_blocking(self._sync.close)

    async def __aenter__(self) -> ThreadPurser:
        await self.start()
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.close()

    def __repr__(self) -> str:
        return f"ThreadPurser(owned={self._owned}, started={self.started})"


class SyncThreadPurser(SyncPurser):
    """Blocking twin of :class:`ThreadPurser`.

    Same engine and thread-safety as :class:`SyncPurser`; the name states the
    pairing: ``ThreadPurser`` is the async view, this is the blocking view.
    """
