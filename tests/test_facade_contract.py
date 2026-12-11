"""Every facade must expose the same declared surface.

The protocols in ``purser.protocols`` are the source of truth; a facade that
drifts fails here before the difference reaches users.
"""

from __future__ import annotations

import inspect

import pytest

from purser import (
    PoolProtocol,
    PoolStats,
    ProcessPurser,
    Purser,
    PurserProtocol,
    RemotePool,
    ResourcePool,
    SyncPool,
    SyncProcessPurser,
    SyncPurser,
    SyncRemotePool,
    SyncThreadPurser,
    ThreadPool,
    ThreadPurser,
)
from purser.pool.admin import PoolAdminView
from purser.protocols import MISSING
from purser.remote import _RemotePoolAdmin, _SyncRemotePoolAdmin
from purser.sync_pool import SyncPoolAdminView
from purser.thread import _ThreadPoolAdmin

_ASYNC_POOLS = (ResourcePool, ThreadPool, RemotePool)
_SYNC_POOLS = (SyncPool, SyncRemotePool)
_MANAGEMENT = (
    Purser,
    ThreadPurser,
    SyncPurser,
    SyncThreadPurser,
    ProcessPurser,
    SyncProcessPurser,
)
_POOL_ADMIN_VIEWS = (
    (ResourcePool, PoolAdminView),
    (ThreadPool, _ThreadPoolAdmin),
    (RemotePool, _RemotePoolAdmin),
    (SyncPool, SyncPoolAdminView),
    (SyncRemotePool, _SyncRemotePoolAdmin),
)
_CORE_METHODS = (
    "acquire",
    "lease",
    "release",
    "renew",
    "stats",
    "upsert",
    "generate",
)
# Read-side data plane every pool facade must offer, whatever its syntax.
_READ_PLANE = (
    "get",
    "require",
    "query",
    "count_matching",
    "counts",
    "leases",
)
# Batch/token operations only the in-process facades ship today.
_EXTENDED_PLANE = (
    "acquire_many",
    "release_consumer",
    "lease_by_token",
)
_ADMIN_VIEW_METHODS = (
    "apply_defaults",
    "ban",
    "unban",
    "suspend",
    "resume",
    "drain",
    "cancel_drain",
    "top_up",
    "force_revoke",
    "recall",
    "maintain",
    "update",
    "switch",
    "move",
    "restore",
    "set_state",
    "validate",
    "validate_check",
)
_POOL_SURFACE = (
    "reconfigure",
    "query",
    "count_matching",
    "counts",
    "describe",
    "get",
    "require",
    "leases",
    "iter_resources",
    "validate_job",
    "validate_jobs",
    "cancel_validate_job",
)
_MANAGEMENT_METHODS = (
    "register_adapter",
    "create_pool",
    "ensure_pool",
    "get_pool",
    "pool_names",
    "delete_pool",
    "start",
    "close",
)


def _public_names(cls: type) -> set[str]:
    return {name for name in dir(cls) if not name.startswith("_")}


@pytest.mark.parametrize("cls", _ASYNC_POOLS)
def test_async_pools_share_the_core_data_plane(cls: type) -> None:
    missing = set(_CORE_METHODS) - _public_names(cls)
    assert not missing, missing
    missing = set(_READ_PLANE) - _public_names(cls)
    assert not missing, missing


@pytest.mark.parametrize("cls", _SYNC_POOLS)
def test_sync_pool_matches_the_sync_protocol(cls: type) -> None:
    missing = set(_CORE_METHODS) - _public_names(cls)
    assert not missing, missing
    missing = set(_READ_PLANE) - _public_names(cls)
    assert not missing, missing


@pytest.mark.parametrize("cls", (ResourcePool, SyncPool, ThreadPool))
def test_local_pools_expose_batch_and_token_parity(cls: type) -> None:
    missing = set(_EXTENDED_PLANE) - _public_names(cls)
    assert not missing, missing


@pytest.mark.parametrize("cls", (RemotePool, SyncRemotePool))
def test_remote_pools_document_their_missing_batch_plane(cls: type) -> None:
    # Pinned gap: the remote facades have no acquire_many/release_consumer and
    # no lease_by_token.  Shipping one must consciously update this contract.
    present = set(_EXTENDED_PLANE) & _public_names(cls)
    assert not present, present


@pytest.mark.parametrize(("pool_cls", "view_cls"), _POOL_ADMIN_VIEWS)
def test_every_pool_routes_admin_ops_through_an_admin_view(
    pool_cls: type, view_cls: type
) -> None:
    names = _public_names(view_cls)
    assert {"ban", "unban"} <= names
    # Thread/Remote admin views mirror the ban/unban pair only; the rest of
    # their ops never existed on those facades (Remote routes via pool_call).
    if view_cls in (PoolAdminView, SyncPoolAdminView):
        assert set(_ADMIN_VIEW_METHODS) <= names


@pytest.mark.parametrize(
    ("pool_cls", "view_cls"),
    [(ResourcePool, PoolAdminView), (SyncPool, SyncPoolAdminView)],
)
def test_core_pools_expose_the_admin_plane(pool_cls: type, view_cls: type) -> None:
    missing_view = set(_ADMIN_VIEW_METHODS) - _public_names(view_cls)
    assert not missing_view, missing_view
    missing_pool = set(_POOL_SURFACE) - _public_names(pool_cls)
    assert not missing_pool, missing_pool


@pytest.mark.parametrize("cls", _MANAGEMENT)
def test_management_facades_share_the_same_calls(cls: type) -> None:
    missing = set(_MANAGEMENT_METHODS) - _public_names(cls)
    assert not missing, missing
    assert isinstance(inspect.getattr_static(cls, "pools"), property)


def test_management_syntax_is_prefix_determined() -> None:
    # Unprefixed facades are awaitable end to end; Sync* facades block.
    for cls in (Purser, ThreadPurser, ProcessPurser):
        for name in ("register_adapter", "create_pool", "ensure_pool", "get_pool"):
            assert inspect.iscoroutinefunction(getattr(cls, name)), name
        for name in ("delete_pool", "start", "close"):
            assert inspect.iscoroutinefunction(getattr(cls, name)), name

    for cls in (SyncPurser, SyncThreadPurser, SyncProcessPurser):
        for name in ("register_adapter", "create_pool", "ensure_pool", "get_pool"):
            assert not inspect.iscoroutinefunction(getattr(cls, name)), name
        for name in ("delete_pool", "start", "close"):
            assert not inspect.iscoroutinefunction(getattr(cls, name)), name


def test_sync_thread_purser_is_the_blocking_thread_purser_pair() -> None:
    assert issubclass(SyncThreadPurser, SyncPurser)
    sync = SyncThreadPurser()
    thread = ThreadPurser(sync=sync)
    assert thread.sync is sync
    assert thread.owned is False


def test_renew_signature_is_uniform() -> None:
    assert inspect.iscoroutinefunction(ResourcePool.renew)
    assert not inspect.iscoroutinefunction(SyncPool.renew)
    assert not inspect.iscoroutinefunction(SyncRemotePool.renew)
    for cls in _ASYNC_POOLS + _SYNC_POOLS:
        params = inspect.signature(cls.renew).parameters
        assert list(params)[1:3] == ["lease", "used"], (cls, params)


def test_missing_sentinel_is_stable() -> None:
    assert MISSING is MISSING
    assert not isinstance(MISSING, (str, bytes, int))


async def test_stats_covers_every_pool_stats_key(purser: Purser) -> None:
    pool = (await purser.ensure_pool("contract-stats", "fakecheck"))
    stats = await pool.stats()
    assert set(PoolStats.__annotations__) <= set(stats)


async def test_builtin_pools_satisfy_the_protocol(purser: Purser) -> None:
    pool = (await purser.ensure_pool("contract-protocol", "fakecheck"))
    assert isinstance(pool, PoolProtocol)
    assert isinstance(purser, PurserProtocol)


def test_lease_objects_expose_native_lifecycle() -> None:
    from purser.core.resource import Lease
    from purser.http.client import HttpLease
    from purser.local.client import RemoteLease, SyncRemoteLease
    from purser.sync_primitives import SyncLease
    from purser.thread import ThreadBatchLease, ThreadLease

    # Each lease follows the paradigm of the facade that hands it out: async
    # facades yield awaitable leases, sync facades yield blocking ones, so no
    # call site ever needs a maybe-await helper.
    assert inspect.iscoroutinefunction(Lease.renew)
    assert inspect.iscoroutinefunction(Lease.release)
    assert inspect.iscoroutinefunction(ThreadLease.renew)
    assert inspect.iscoroutinefunction(ThreadLease.release)
    assert inspect.iscoroutinefunction(ThreadBatchLease.release_all)
    assert inspect.iscoroutinefunction(HttpLease.renew)
    assert inspect.iscoroutinefunction(HttpLease.release)
    assert inspect.iscoroutinefunction(RemoteLease.renew)
    assert inspect.iscoroutinefunction(RemoteLease.release)
    assert not inspect.iscoroutinefunction(SyncRemoteLease.renew)
    assert not inspect.iscoroutinefunction(SyncRemoteLease.release)
    assert not inspect.iscoroutinefunction(SyncLease.renew)
    assert not inspect.iscoroutinefunction(SyncLease.release)


async def test_embedded_lease_release_returns_slots(make_pool) -> None:
    from conftest import seed

    from purser import AcquireRequest

    pool = (await make_pool(acquire_mode="lease"))
    [rid] = await seed(pool, n=1)
    lease = await pool.acquire(AcquireRequest(consumer="contract"))

    assert await lease.renew() == lease.expires_at
    assert await lease.release(outcome="ok", used=1, latency_ms=5.0) is True

    resource = await pool.storage.get(pool.name, rid)
    assert resource is not None
    assert resource.slots.used_slots == 0
    assert resource.used_count == 1
    # Releasing again is a no-op rather than a double free.
    assert await lease.release() is True
    assert resource.slots.used_slots == 0


def test_unbound_lease_lifecycle_points_at_the_pool() -> None:
    from purser.core.resource import Lease

    lease = Lease.new("p", "r")
    with pytest.raises(RuntimeError, match=r"pool\.release\(lease\)"):
        import asyncio

        asyncio.run(lease.release())
    with pytest.raises(RuntimeError, match=r"pool\.renew\(lease\)"):
        import asyncio

        asyncio.run(lease.renew())
