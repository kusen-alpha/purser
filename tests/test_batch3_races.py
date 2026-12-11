"""Batch 3 regressions: lease ticker, scheduler replacement, unban loop,
rate admission order, ban ordering, sync timeout compensation, cross-loop
primitives and latency passthrough.

Each test pins one defect from the purser correctness review; the docstrings
name the failure the old code reproduced.
"""

from __future__ import annotations

import asyncio
import time

import pytest
from conftest import FakeChecker, seed

from purser import AcquireRequest, Purser, SyncPurser
from purser.backends.base import ResourcePatch
from purser.core.lease import LeaseManager
from purser.core.resource import Lease
from purser.core.scheduler import PeriodicScheduler
from purser.core.state import ResourceState
from purser.errors import PoolExhausted
from purser.protocols import PoolProtocol, SyncPoolProtocol
from purser.remote import RemotePool, SyncRemotePool

# -- P0-8: heartbeat ticker frozen interval and closed manager ---------------


async def test_lease_ticker_rereads_the_heartbeat_interval():
    """The first tick used to freeze the interval for the ticker's lifetime."""

    manager = LeaseManager(heartbeat_interval=60.0)
    renewed: list[str] = []

    async def renew(lease: Lease) -> bool:
        renewed.append(lease.token)
        return True

    lease = Lease.new("p", "r1", ttl=3600.0)
    try:
        manager.register(lease, renew)
        manager.heartbeat_interval = 0.05
        for _ in range(100):
            if renewed:
                break
            await asyncio.sleep(0.02)
        assert renewed  # a frozen 60s interval never renews inside the test
    finally:
        await manager.close()


async def test_register_after_close_restarts_the_ticker():
    """close() left the manager permanently closed; a later register did not renew."""

    manager = LeaseManager(heartbeat_interval=0.02)
    renewed: list[str] = []

    async def renew(lease: Lease) -> bool:
        renewed.append(lease.token)
        return True

    lease = Lease.new("p", "r1", ttl=3600.0)
    await manager.close()
    manager.register(lease, renew)
    try:
        assert manager._ticker is not None
        for _ in range(100):
            if renewed:
                break
            await asyncio.sleep(0.02)
        assert renewed
    finally:
        await manager.close()


# -- P1-2: renewal stampede -------------------------------------------------


async def test_heartbeat_renewals_are_bounded_and_jittered():
    """One tick used to launch every due renewal at once."""

    manager = LeaseManager(heartbeat_interval=0.02)
    active = 0
    peak = 0
    renewed = 0

    async def renew(lease: Lease) -> bool:
        nonlocal active, peak, renewed
        active += 1
        peak = max(peak, active)
        try:
            await asyncio.sleep(0.05)
        finally:
            active -= 1
        renewed += 1
        lease.heartbeat_at = time.time()
        return True

    leases = [Lease.new("p", f"r{i}", ttl=3600.0) for i in range(32)]
    try:
        for lease in leases:
            manager.register(lease, renew)
            assert 0.0 <= manager._jitter[lease.token] < 1.0
        for _ in range(200):
            if renewed >= len(leases):
                break
            await asyncio.sleep(0.02)
        assert renewed >= len(leases)
        assert peak <= LeaseManager._RENEW_CONCURRENCY
    finally:
        await manager.close()


def test_heartbeat_jitter_is_deterministic_and_spread():
    manager = LeaseManager()
    values = {manager._jitter_for(f"token-{i}") for i in range(50)}
    assert all(0.0 <= value < 1.0 for value in values)
    assert len(values) > 1
    assert manager._jitter_for("token-1") == manager._jitter_for("token-1")


# -- P1-12b: scheduler replacement -----------------------------------------


async def test_replacing_a_task_waits_for_the_cancelled_runner():
    """add() used to start the new runner while the old run() was still going."""

    scheduler = PeriodicScheduler()
    retired = asyncio.Event()
    started_second = asyncio.Event()

    async def old_run() -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            await asyncio.sleep(0.05)  # cleanup the replacement must wait for
            retired.set()
            raise

    async def new_run() -> None:
        started_second.set()

    try:
        scheduler.add("x", 0.01, old_run)
        await scheduler.start()
        await asyncio.sleep(0.03)  # let old_run() block inside the runner
        scheduler.add("x", 0.01, new_run)
        await asyncio.sleep(0.02)
        assert not started_second.is_set()
        await asyncio.wait_for(retired.wait(), 1.0)
        await asyncio.wait_for(started_second.wait(), 1.0)
    finally:
        await scheduler.stop()


# -- P0-13: cross-loop facade primitives -----------------------------------


def test_lifecycle_lock_is_recreated_per_loop():
    """A constructor-created Lock raised 'bound to a different event loop'."""

    purser = Purser(maintenance_enabled=False)

    async def acquire() -> asyncio.Lock:
        lock = purser._get_lifecycle_lock()
        assert purser._get_lifecycle_lock() is lock
        async with lock:
            return lock

    first = asyncio.run(acquire())
    second = asyncio.run(acquire())
    assert first is not second


# -- P0-14: latency passthrough --------------------------------------------


class _RecordingClient:
    def __init__(self) -> None:
        self.calls: list[float | None] = []

    def release(
        self,
        pool: str,
        lease: object,
        *,
        outcome: object = None,
        used: int | None = None,
        latency_ms: float | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, bool]:
        self.calls.append(latency_ms)
        return {"ok": True}


async def test_remote_pool_forwards_latency_ms():
    client = _RecordingClient()
    pool = RemotePool(client, "p")  # type: ignore[arg-type]
    assert isinstance(pool, PoolProtocol)
    assert await pool.release("tok", outcome="ok", used=1, latency_ms=12.5)
    assert client.calls == [12.5]


def test_sync_remote_pool_forwards_latency_ms():
    client = _RecordingClient()
    pool = SyncRemotePool(client, "p")  # type: ignore[arg-type]
    assert isinstance(pool, SyncPoolProtocol)
    assert pool.release("tok", outcome="ok", latency_ms=7.0)
    assert client.calls == [7.0]


# -- P1-10: sync timeout compensation --------------------------------------


def test_sync_acquire_timeout_returns_the_committed_lease():
    """A caller timeout used to abandon a lease the loop had just committed."""

    with SyncPurser(maintenance_enabled=False) as ps:
        ps.register_adapter(FakeChecker())
        pool = ps.create_pool("p", "fakecheck")
        pool.upsert(
            [{"id": "r1", "host": "127.0.0.1", "port": 8080}],
            import_validate="on_import",
        )
        async_pool = pool._pool

        async def slow_acquire() -> Lease:
            await asyncio.sleep(0.05)
            return await async_pool.acquire(AcquireRequest(consumer="c", timeout=1))

        with pytest.raises(TimeoutError):
            pool._acquire_wrapped(slow_acquire, timeout=0.005)

        deadline = time.time() + 2.0
        while time.time() < deadline:
            if pool.require("r1").slots.used_slots == 0:
                break
            time.sleep(0.02)
        resource = pool.require("r1")
        assert resource.slots.used_slots == 0
        assert resource.state is ResourceState.IDLE

        # The slot is really back: a fresh acquire succeeds and releases.
        lease = pool.acquire(timeout=2)
        assert lease.rid == "r1"
        assert lease.release() is True


# -- P0-1: ban ordering ----------------------------------------------------


async def test_ban_flips_state_before_revoking_and_blocks_acquire(make_pool):
    """Revoking first left a window where an acquire could slip into a ban."""

    pool = await make_pool()
    await pool.upsert(
        [{"id": "r1", "host": "127.0.0.1", "port": 8080, "max_slots": 2}],
        import_validate="on_import",
    )
    first = await pool.acquire(AcquireRequest(consumer="a", timeout=5))
    second = await pool.acquire(AcquireRequest(consumer="b", timeout=5))
    assert first.rid == second.rid == "r1"

    await pool.admin.ban("r1", reason="hard failure")

    resource = await pool.require("r1")
    assert resource.state is ResourceState.BANNED
    assert resource.slots.used_slots == 0
    # Once the state is BANNED no new acquire can start.
    with pytest.raises(PoolExhausted):
        await pool.acquire(AcquireRequest(consumer="c", timeout=0.1))
    # A force-revoked lease still releases idempotently.
    assert await second.release() is True


# -- P0-9: auto-unban backoff and cap --------------------------------------


async def _patch_meta(pool, rid: str, **meta: object) -> None:
    resource = await pool.get(rid)
    await pool.storage.set_state(
        pool.name,
        rid,
        resource.version,
        expect_state=resource.state,
        patch=ResourcePatch(meta_patch={**resource.meta, **meta}),
    )


async def test_auto_unban_backs_off_exponentially(make_pool):
    pool = await make_pool(
        unban_mode="auto_after_ttl", unban_after=100.0, unban_max_attempts=5
    )
    [rid] = await seed(pool, n=1)
    for _ in range(3):
        await pool._validation.on_failure(rid, "bad", operator="system")
    assert (await pool.get(rid)).state is ResourceState.BANNED
    # One failed auto-unban cycle: the next retry waits 100 * 2**1 seconds.
    await _patch_meta(pool, rid, unban_attempts=1, banned_at=time.time() - 150)
    await pool.admin.maintain("periodic_unban")
    assert (await pool.get(rid)).state is ResourceState.BANNED

    await _patch_meta(pool, rid, banned_at=time.time() - 250)
    await pool.admin.maintain("periodic_unban")
    assert (await pool.get(rid)).state is ResourceState.IDLE


async def test_auto_unban_stops_at_the_cap_until_manual_unban(make_pool):
    pool = await make_pool(
        unban_mode="auto_after_ttl", unban_after=0.0, unban_max_attempts=2
    )
    [rid] = await seed(pool, n=1)
    for _ in range(3):
        await pool._validation.on_failure(rid, "bad", operator="system")
    await _patch_meta(pool, rid, unban_attempts=2, banned_at=time.time() - 3600)
    await pool.admin.maintain("periodic_unban")
    assert (await pool.get(rid)).state is ResourceState.BANNED

    # A manual unban is an operator decision and still works.
    await pool.admin.unban(rid)
    assert (await pool.get(rid)).state is ResourceState.IDLE


# -- P1-12a: rate admission is FIFO ----------------------------------------


async def test_token_bucket_waiters_are_admitted_in_arrival_order(make_pool):
    """Store-and-race used to let a later waiter steal the token."""

    pool = await make_pool(rate_limit=50.0, rate_burst=1, scheduler="token_bucket")
    await seed(pool, n=1)
    lease_service = pool._lease
    bucket = lease_service._rate_bucket("c")
    bucket.consume(asyncio.get_running_loop().time())  # drain the burst
    order: list[str] = []

    async def waiter(tag: str) -> None:
        await lease_service._admit_rate(AcquireRequest(consumer="c", timeout=5))
        order.append(tag)

    first = asyncio.create_task(waiter("a"))
    await asyncio.sleep(0.005)
    second = asyncio.create_task(waiter("b"))
    await asyncio.gather(first, second)
    assert order == ["a", "b"]

    lease_service.reset_rate_limits()
    assert lease_service._rate_locks == {}
