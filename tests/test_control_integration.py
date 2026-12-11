from __future__ import annotations

import asyncio

import fakeredis
import pytest
from conftest import FakeChecker, seed

from purser import Purser
from purser.control.validation_store import ValidationStore
from purser.core.state import ResourceState
from purser.errors import (
    BackendUnavailable,
    BadConfig,
    LeaseLost,
    NoSuitableResource,
    PoolExhausted,
)


@pytest.fixture
async def control_instances(tmp_path, monkeypatch):
    monkeypatch.setenv("PURSER_ALLOW_SHARED_BACKENDS", "1")
    server = fakeredis.FakeServer()
    db = str(tmp_path / "control.db")
    instances = []
    try:
        for _ in range(2):
            purser = Purser(
                maintenance_enabled=False,
                storage="sqlite",
                coordination="redis",
                sqlite_path=db,
                redis_client=fakeredis.aioredis.FakeRedis(server=server),
            )
            (await purser.register_adapter(FakeChecker()))
            instances.append(purser)
        first = await instances[0].ensure_pool("shared", "fakecheck", max_leases_per_consumer=1)
        second = await instances[1].ensure_pool("shared", "fakecheck", max_leases_per_consumer=1)
        monkeypatch.delenv("PURSER_ALLOW_SHARED_BACKENDS")
        await asyncio.gather(*(instance.start() for instance in instances))
        await seed(first, n=2)
        yield first, second
    finally:
        for instance in instances:
            if instance.started:
                await instance.close()


async def test_cutover_requires_drain_and_is_one_way(control_instances):
    first, second = control_instances
    lease = await first.acquire(consumer="old")
    with pytest.raises(BadConfig, match="drained"):
        await first.enable_control_plane()
    await first.release(lease)

    assert await first.enable_control_plane() == 2
    assert await second.enable_control_plane() == 2
    assert await first._lease.control_enabled()
    assert await second._lease.control_enabled()


async def test_v1_probe_is_cached_until_cutover_invalidates_it(control_instances):
    first, _ = control_instances
    lease = await first.acquire(consumer="cached")
    await first.release(lease)
    assert not await first._lease.control_enabled()  # primes the v1 verdict

    async def _probe_again(pool: str) -> dict:
        raise AssertionError("a v1 pool must not re-probe before the TTL")

    # Instance attribute shadows the bound method; deleting it restores it.
    first.storage.control_pool_state = _probe_again  # type: ignore[method-assign]
    try:
        assert not await first._lease.control_enabled()
    finally:
        del first.storage.control_pool_state

    assert await first.enable_control_plane() == 2
    assert await first._lease.control_enabled()  # invalidated by the cutover


async def test_cutover_backfills_exact_legacy_lease(control_instances):
    first, second = control_instances
    lease = await first.acquire(consumer="legacy")

    assert await first.enable_control_plane(backfill=True) == 2
    assert await second._lease.control_enabled()
    holding = await second._lease.control.store.get_holding(first.name, lease.token)
    assert holding is not None and holding["status"] == "active"
    assert await second.release(lease)
    assert (await first.get(lease.rid)).slots.used_slots == 0


async def test_v2_batch_import_creates_and_runs_durable_job(control_instances):
    first, _ = control_instances
    await first.enable_control_plane()

    report = await first.upsert(
        [{"id": "durable-0", "host": "127.0.0.1", "port": 9000}],
        import_validate="batch",
        batch_id="durable-import",
    )
    assert not report.errors
    store = ValidationStore(first.storage)
    # A one-resource batch can finish validating before this first status
    # read; the drain below still proves the durable path ran end to end.
    job = await store.get_job(first.name, "durable-import")
    assert job is not None
    assert job["status"] in {"queued", "running", "completed"}
    assert first._validation._durable_runner is not None

    async def _drain() -> None:
        while True:
            job = await store.get_job(first.name, "durable-import")
            if job is not None and job["status"] in {
                "completed",
                "failed",
                "cancelled",
            }:
                return
            await asyncio.sleep(0.01)

    await asyncio.wait_for(_drain(), 5)
    job = await store.get_job(first.name, "durable-import")
    assert (await first.get("durable-0")).state is ResourceState.IDLE


async def test_redis_projection_loss_fails_closed_and_rebuilds(control_instances):
    first, second = control_instances
    await first.enable_control_plane()
    lost = await first.acquire(consumer="lost")
    survivor = await second.acquire(consumer="survivor")
    original_expiry = lost.expires_at

    await first._coordination._client.flushall()

    with pytest.raises(LeaseLost, match="no longer registered"):
        await first.renew(lost, used=1)
    holding = await second._lease.control.store.get_holding(first.name, lost.token)
    assert holding is not None and holding["expires_at"] == original_expiry
    assert await second.release(lost, used=1)
    assert sum(
        [(await first.get(f"r-{index}")).slots.used_slots for index in range(2)]
    ) == 1

    await second._reconcile_leases(grace=0)
    projection = await first._coordination.control_lease(first.name, survivor.token)
    assert projection is not None and projection["status"] == "active"
    assert await first.renew(survivor, used=1)
    assert await second.release(survivor)


async def test_acquire_fails_closed_when_redis_prepare_is_unavailable(
    control_instances, monkeypatch
):
    first, _ = control_instances
    await first.enable_control_plane()

    async def unavailable(*args, **kwargs):
        raise BackendUnavailable("redis unavailable")

    monkeypatch.setattr(first._coordination, "prepare_control_lease", unavailable)
    with pytest.raises(BackendUnavailable):
        await first.acquire(consumer="alice", idempotency_key="redis-down", timeout=0)

    assert await first._lease.control.holdings() == []
    assert sum(
        [(await first.get(f"r-{index}")).slots.used_slots for index in range(2)]
    ) == 0


async def test_two_instances_share_acquire_renew_release_and_replay(control_instances):
    first, second = control_instances
    await first.enable_control_plane()

    lease = await first.acquire(consumer="alice", idempotency_key="buy-1")
    replay = await second.acquire(consumer="alice", idempotency_key="buy-1")
    assert replay.token == lease.token
    assert (await second.get(lease.rid)).slots.used_slots == 1

    with pytest.raises((NoSuitableResource, PoolExhausted)):
        await second.acquire(consumer="alice", timeout=0)

    assert await second.renew(lease, used=3)
    assert await second.release(lease, used=4)
    assert (await first.get(lease.rid)).slots.used_slots == 0
    assert await second.release(lease, used=5)
    assert (await first.get(lease.rid)).slots.used_slots == 0


async def test_cross_instance_consumer_cap_and_mutex_are_atomic(control_instances):
    first, second = control_instances
    await first.enable_control_plane()
    for rid in ("r-0", "r-1"):
        await first.admin.update(rid, mutex_group="shared", reason="test")

    async def attempt(index: int):
        pool = first if index % 2 else second
        try:
            return await pool.acquire(
                consumer="alice", idempotency_key=f"race-{index}", timeout=0
            )
        except (NoSuitableResource, PoolExhausted):
            return None

    results = await asyncio.gather(*(attempt(index) for index in range(8)))
    leases = [result for result in results if result is not None]
    assert len(leases) == 1
    assert len(await first._lease.control.holdings()) == 1
    await first.release(leases[0])


async def test_cross_instance_preemption_uses_durable_holding(control_instances):
    first, second = control_instances
    first.reconfigure(preemptible=True, preempt_threshold=5)
    second.reconfigure(preemptible=True, preempt_threshold=5)
    await first.enable_control_plane()
    await first.admin.ban("r-1", reason="test")
    low = await first.acquire(consumer="low", priority=1)
    first._leases.unregister(low.token)

    high = await second.acquire(consumer="high", priority=10)

    assert high.token != low.token
    holding = await first._lease.control.store.get_holding(first.name, low.token)
    assert holding is not None and holding["status"] == "revoked"
    await second.release(high)


async def test_cross_instance_revoke_and_async_ban(control_instances):
    first, second = control_instances
    await first.enable_control_plane()
    lease = await first.acquire(consumer="alice")
    assert await second.admin.force_revoke(lease.rid, token=lease.token, reason="test")
    assert (await first.get(lease.rid)).slots.used_slots == 0

    lease = await second.acquire(consumer="bob")
    intent_id = await first.admin.start_ban(lease.rid, reason="test", operator="tester")
    assert intent_id is not None
    for _ in range(100):
        operation = await first._lease.control.operation(intent_id)
        assert operation is not None
        if operation["status"] in {"succeeded", "failed", "compensated"}:
            break
        await asyncio.sleep(0.01)
    resource = await second.get(lease.rid)
    assert resource is not None and resource.state is ResourceState.BANNED
    assert (await first.get(lease.rid)).slots.used_slots == 0
    operation = await first._lease.control.operation(intent_id)
    assert operation is not None and operation["status"] == "succeeded"


async def _expire_intents(pool):
    def expire():
        with pool.storage._conn:
            pool.storage._conn.execute(
                "UPDATE operation_intents SET lease_until = 0 WHERE pool = ?",
                (pool.name,),
            )

    async with pool.storage._lock:
        await pool.storage._run_blocking(expire)


@pytest.mark.parametrize(
    "boundary",
    [
        "sql_before",
        "sql_after",
        "redis_confirm_before",
        "redis_confirm_after",
        "adapter_before",
        "adapter_after",
    ],
)
async def test_acquire_crash_boundaries_are_recovered_once(
    control_instances, monkeypatch, boundary
):
    first, second = control_instances
    await first.enable_control_plane()
    control = first._lease.control

    with monkeypatch.context() as patch:
        if boundary.startswith("sql"):
            original = control.store.commit_acquire

            async def commit(*args, **kwargs):
                if boundary == "sql_before":
                    raise asyncio.CancelledError
                await original(*args, **kwargs)
                raise asyncio.CancelledError

            patch.setattr(control.store, "commit_acquire", commit)
        elif boundary.startswith("redis_confirm"):
            original_confirm = first._coordination.confirm_control_lease

            async def confirm(*args, **kwargs):
                if boundary == "redis_confirm_before":
                    raise asyncio.CancelledError
                await original_confirm(*args, **kwargs)
                raise asyncio.CancelledError

            patch.setattr(first._coordination, "confirm_control_lease", confirm)
        else:
            original_hook = first.adapter.on_acquire

            async def hook(*args, **kwargs):
                if boundary == "adapter_before":
                    raise asyncio.CancelledError
                await original_hook(*args, **kwargs)
                raise asyncio.CancelledError

            patch.setattr(first.adapter, "on_acquire", hook)

        with pytest.raises(asyncio.CancelledError):
            await first.acquire(consumer="crash", idempotency_key=f"fault-{boundary}")

    await _expire_intents(first)
    await second._reconcile_leases(grace=0)
    lease = await first.acquire(consumer="crash", idempotency_key=f"fault-{boundary}")
    assert lease is not None
    assert (await second.get(lease.rid)).slots.used_slots == 1
    holdings = await second._lease.control.holdings(lease.rid)
    assert len(holdings) == 1 and holdings[0]["status"] == "active"
    assert await second.release(lease)
    assert (await first.get(lease.rid)).slots.used_slots == 0


async def test_release_crash_after_commit_is_idempotent(control_instances, monkeypatch):
    first, second = control_instances
    await first.enable_control_plane()
    lease = await first.acquire(consumer="crash")

    async def interrupted(*args, **kwargs):
        raise asyncio.CancelledError

    monkeypatch.setattr(second._coordination, "unregister_control_lease", interrupted)
    with pytest.raises(asyncio.CancelledError):
        await second.release(lease)
    monkeypatch.undo()
    assert (await first.get(lease.rid)).slots.used_slots == 0
    assert await first.release(lease)
    assert (await second.get(lease.rid)).slots.used_slots == 0
