"""ThreadPurser / ThreadPool facade plus AdapterSpec validation."""

from __future__ import annotations

import pickle

import pytest
from facade_adapters import FacadeAdapter

from purser import (
    AcquireRequest,
    AdapterSpec,
    SyncPurser,
    ThreadPool,
    ThreadPurser,
)
from purser.errors import (
    BadConfig,
    IsolationConflict,
    LeaseLimitReached,
    PoolExists,
    PoolNotFound,
)


def test_adapter_spec_of_importable_class():
    spec = AdapterSpec.of(FacadeAdapter)
    assert spec.path.endswith(":FacadeAdapter")
    assert spec.to_dict() == {"path": spec.path, "kwargs": {}}


def test_adapter_spec_rejects_locals_and_non_json():
    class LocalAdapter(FacadeAdapter):
        pass

    with pytest.raises(BadConfig):
        AdapterSpec.of(LocalAdapter)
    with pytest.raises(BadConfig):
        AdapterSpec.of(FacadeAdapter, marker=object())


async def test_thread_facade_data_plane():
    async with ThreadPurser() as ps:
        await ps.register_adapter(FacadeAdapter())
        pool = await ps.create_pool("devices", "facade")
        assert isinstance(pool, ThreadPool)
        assert await ps.pool_names() == ["devices"]
        assert list(ps.pools) == ["devices"]
        assert ps.pools["devices"].name == "devices"
        assert (await ps.get_pool("devices")).name == "devices"
        assert (await ps.get_pool("devices")).kind == "facade"
        assert await ps.get_pool("missing", default=None) is None

        report = await pool.upsert([{"id": "a", "host": "10.0.0.1"}])
        assert report.imported == 1, report

        async with pool.lease(consumer="tests") as lease:
            assert lease.payload["host"] == "10.0.0.1"
            lease.outcome = "ok"

        stats = await pool.stats()
        assert stats["total"] == 1, stats

        removed = await ps.delete_pool("devices", force=True)
        assert removed["removed"] == 1, removed
        assert await ps.pool_names() == []
        assert ps.pools == {}
        assert await ps.get_pool("devices", default=None) is None

    assert ps.closed


async def test_thread_facade_pool_is_read_only():
    async with ThreadPurser() as ps:
        await ps.register_adapter(FacadeAdapter())
        with pytest.raises(PoolNotFound):
            await ps.get_pool("missing")
        assert await ps.get_pool("missing", default=None) is None
        with pytest.raises(TypeError):
            await ps.get_pool("missing", "facade")


async def test_thread_facade_ensure_pool_is_idempotent():
    async with ThreadPurser() as ps:
        await ps.register_adapter(FacadeAdapter())
        created = await ps.ensure_pool("devices", "facade")
        again = await ps.ensure_pool("devices", "facade", max_slots=9)
        assert again.name == created.name and again.kind == created.kind
        assert (await ps.get_pool("devices")).name == "devices"
        with pytest.raises(BadConfig):
            await ps.ensure_pool("devices", "other-kind")
        with pytest.raises(PoolExists):
            await ps.create_pool("devices", "facade")


async def test_thread_facade_pickle_is_rejected():
    ps = ThreadPurser()
    try:
        await ps.start()
        (await ps.register_adapter(FacadeAdapter()))
        pool = (await ps.create_pool("devices", "facade"))
        with pytest.raises(IsolationConflict):
            pickle.dumps(ps)
        with pytest.raises(IsolationConflict):
            pickle.dumps(pool)
    finally:
        await ps.close()


async def test_thread_facade_attach_leaves_kernel_running():
    sync = SyncPurser()
    sync.start()
    try:
        sync.register_adapter(FacadeAdapter())
        ps = ThreadPurser(sync=sync)
        assert not ps.owned
        await ps.start()
        pool = (await ps.create_pool("devices", "facade"))
        await pool.upsert([{"id": "b"}])
        await ps.close()
        assert not sync.closed
        assert sync.pool_names() == ["devices"]
    finally:
        sync.close()


async def test_sync_facade_lease_mark_used_enforces_limit():
    sync = SyncPurser()
    sync.start()
    try:
        sync.register_adapter(FacadeAdapter())
        pool = sync.create_pool("devices", "facade")
        pool.upsert([{"id": "b"}])

        lease = pool.acquire(req=AcquireRequest(consumer="c", use_limit=2))
        assert lease.mark_used() == 1
        assert lease.mark_used() == 2
        with pytest.raises(LeaseLimitReached):
            lease.mark_used()
        assert lease.used == 2
        assert pool.release(lease) is True
    finally:
        sync.close()
