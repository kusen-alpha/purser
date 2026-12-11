"""Lifecycle edges: shutdown wakes waiters, reap resilience, duplicate runs."""

from __future__ import annotations

import asyncio
import time

import pytest
from conftest import FakeChecker, seed

from purser import Purser
from purser.backends.base import ResourcePatch
from purser.core.lease import LeaseManager
from purser.core.resource import AcquireRequest, Lease
from purser.core.state import ResourceState
from purser.errors import NotStarted, PoolExhausted


async def test_runtime_ops_auto_start_management_ops_do_not():
    ps = Purser(maintenance_enabled=False)
    (await ps.register_adapter(FakeChecker()))
    pool = (await ps.create_pool("proxies", "fakecheck"))
    try:
        assert ps.started is False and pool.started is False
        # Management plane stays usable for offline preloading.
        report = await pool.upsert(
            [{"id": "p1", "host": "1.1.1.1", "port": 8080}],
            import_validate="on_import",
        )
        assert report.imported == 1
        assert await pool.get("p1") is not None
        assert len(await pool.query()) == 1

        # First runtime use auto-starts the Purser; no explicit start() needed.
        lease = await pool.acquire(AcquireRequest(consumer="c"))
        assert lease.rid == "p1"
        await pool.release(lease)
        assert ps.started is True and pool.started is True

        async with pool.lease(AcquireRequest(consumer="c")) as lease:
            assert lease.rid == "p1"

        batch = await pool.acquire_many(1)
        assert len(batch) == 1
        await batch.release_all(pool)
    finally:
        await ps.close()

    assert ps.started is False and pool.started is False
    with pytest.raises(NotStarted):
        await pool.acquire(AcquireRequest(consumer="late"))


async def test_pool_created_after_start_is_immediately_usable():
    async with Purser(maintenance_enabled=False) as ps:
        await ps.register_adapter(FakeChecker())
        pool = await ps.create_pool("proxies", "fakecheck")
        await pool.upsert(
            [{"id": "p1", "host": "1.1.1.1", "port": 8080}],
            import_validate="on_import",
        )
        # create_pool() starts the pool on a pending task; acquire must wait for
        # that reconcile instead of racing it.
        lease = await pool.acquire(AcquireRequest(consumer="c"))
        assert lease.rid == "p1"
        await pool.release(lease)


async def test_close_fails_inflight_waiters_promptly(make_pool):
    pool = (await make_pool())
    [rid] = await seed(pool, n=1)
    holder = await pool.acquire(AcquireRequest(consumer="holder"))
    assert holder.rid == rid
    waiter = asyncio.create_task(
        pool.acquire(AcquireRequest(consumer="waiter", timeout=30.0))
    )
    await asyncio.sleep(0.2)  # let the waiter enqueue
    await pool.close()
    with pytest.raises(PoolExhausted):
        await asyncio.wait_for(waiter, timeout=2.0)
    assert pool._waiters == []


async def test_close_fails_acquire_parked_before_enqueue(make_pool, monkeypatch):
    """An acquire still in its pre-queue checks when close() runs must not
    resume onto closed storage; it should surface PoolExhausted."""

    pool = (await make_pool())
    await seed(pool, n=1)
    await pool.acquire(AcquireRequest(consumer="holder"))

    real_counts = pool._lease._counts

    async def slow_counts():
        await asyncio.sleep(0.5)
        return await real_counts()

    monkeypatch.setattr(pool._lease, "_counts", slow_counts)
    waiter = asyncio.create_task(
        pool.acquire(AcquireRequest(consumer="waiter", timeout=30.0))
    )
    await asyncio.sleep(0.1)  # the waiter is parked inside the pre-queue counts
    await asyncio.wait_for(pool.close(), timeout=10.0)
    with pytest.raises(PoolExhausted):
        await asyncio.wait_for(waiter, timeout=2.0)


async def test_reap_survives_failing_on_expire():
    manager = LeaseManager()
    reported: list[str] = []

    async def on_expire(lease: Lease) -> None:
        if lease.consumer == "boom":
            raise RuntimeError("reap handler failed")
        reported.append(lease.consumer or "")

    manager.on_expire = on_expire
    lease_a = Lease.new("p", "a", consumer="a", ttl=-1.0)
    lease_b = Lease.new("p", "b", consumer="b", ttl=-1.0)
    lease_boom = Lease.new("p", "x", consumer="boom", ttl=-1.0)
    manager._leases = {
        lease_a.token: lease_a,
        lease_b.token: lease_b,
        lease_boom.token: lease_boom,
    }
    await manager.reap()
    assert set(reported) == {"a", "b"}  # one bad handler does not stop the sweep


async def test_concurrent_duplicate_maintenance_safe(make_pool):
    pool = (await make_pool())
    [rid] = await seed(pool, n=1)
    await pool._validation.on_failure(rid, "flaky", operator="system")
    res = await pool.get(rid)
    assert res is not None and res.state is ResourceState.QUARANTINED
    await pool.storage.set_state(
        pool.name,
        rid,
        res.version,
        expect_state=res.state,
        patch=ResourcePatch(meta_patch={"quarantine_until": time.time() - 1.0}),
    )
    results = await asyncio.gather(
        pool.admin.maintain("quarantine_gc"),
        pool.admin.maintain("quarantine_gc"),
    )
    # Concurrent duplicate sweeps are idempotent: at least one moved it and no
    # double-transition corrupts the resource (a second run re-applies IDLE).
    assert sum(r["quarantine_gc"] for r in results) >= 1
    res = await pool.get(rid)
    assert res is not None and res.state is ResourceState.IDLE
    assert res.slots.used_slots == 0


async def test_allow_duplicate_second_lease_same_consumer(make_pool):
    pool = (await make_pool(max_slots=2))
    [rid] = await seed(pool, n=1)
    first = await pool.acquire(AcquireRequest(consumer="c"))
    second = await pool.acquire(
        AcquireRequest(consumer="c", allow_duplicate=True)
    )
    assert first.rid == second.rid == rid
    assert first.token != second.token
    res = await pool.get(rid)
    assert res is not None and res.state is ResourceState.FULL
    assert res.slots.used_slots == 2
    await pool.release(first)
    await pool.release(second)
    res = await pool.get(rid)
    assert res is not None and res.slots.used_slots == 0
