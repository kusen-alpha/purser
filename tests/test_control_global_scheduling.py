from __future__ import annotations

import logging
from typing import Any

import fakeredis
import pytest
from conftest import FakeChecker, seed

from purser import Purser
from purser.core.resource import AcquireRequest
from purser.errors import BackendUnavailable, BadState, PoolExhausted


@pytest.fixture
async def global_pool_factory(tmp_path):
    server = fakeredis.FakeServer()
    instances: list[Purser] = []

    async def factory(name: str = "global", *, n: int = 3, **config: Any):
        purser = Purser(
            maintenance_enabled=False,
            storage="sqlite",
            coordination="redis",
            sqlite_path=str(tmp_path / f"{name}.db"),
            redis_client=fakeredis.aioredis.FakeRedis(server=server),
        )
        purser.register_adapter(FakeChecker())
        instances.append(purser)
        pool = purser.ensure_pool(name, "fakecheck", **config)
        await purser.start()
        await seed(pool, n=n)
        assert await pool.enable_control_plane() == 2
        return pool

    try:
        yield factory
    finally:
        for purser in reversed(instances):
            if purser.started:
                await purser.close()


def _execute(pool, sql: str, params: tuple[Any, ...] = ()) -> None:
    pool.storage._conn.execute(sql, params)
    pool.storage._conn.commit()


def _holding(pool, token: str) -> dict[str, Any]:
    row = pool.storage._conn.execute(
        "SELECT * FROM consumer_holdings WHERE pool = ? AND token = ?",
        (pool.name, token),
    ).fetchone()
    assert row is not None
    return dict(row)


async def test_v2_stale_local_cap_and_holds_do_not_reject(
    global_pool_factory, monkeypatch
):
    pool = await global_pool_factory(max_leases_per_consumer=1)
    service = pool._lease
    service.consumer_holds["alice"].update({"r-0", "r-1", "r-2"})
    monkeypatch.setattr(service, "_consumer_lease_count", lambda _consumer: 99)

    lease = await pool.acquire(AcquireRequest(consumer="alice", timeout=0))

    assert lease.consumer == "alice"
    assert len(await service.control.holdings()) == 1
    with pytest.raises(PoolExhausted) as exc:
        await pool.acquire(AcquireRequest(consumer="alice", timeout=0))
    assert "consumer_limit=1" not in str(exc.value)
    await pool.release(lease)


async def test_v2_sql_mutex_remains_authoritative(global_pool_factory):
    pool = await global_pool_factory()
    for rid in ("r-0", "r-1", "r-2"):
        await pool.admin.update_resource(rid, mutex_group="group", reason="test")
    first = await pool.acquire(AcquireRequest(rid="r-0", consumer="alice"))
    pool._lease.consumer_holds["alice"].add(first.rid)

    with pytest.raises(PoolExhausted):
        await pool.acquire(AcquireRequest(consumer="alice", timeout=0))

    holdings = await pool._lease.control.holdings()
    assert [(item["rid"], item["token"]) for item in holdings] == [
        (first.rid, first.token)
    ]
    await pool.release(first)


async def test_v2_sql_enforces_duplicate_unless_explicitly_allowed(global_pool_factory):
    pool = await global_pool_factory()
    await pool.admin.update_resource("r-0", max_slots=2, reason="test")
    service = pool._lease
    request = AcquireRequest(rid="r-0", consumer="alice")

    first = await service._commit(request, "r-0")
    assert first is not None
    replay = await pool.acquire(request)
    assert replay.token == first.token
    assert await service._commit(request, "r-0") is None

    duplicate = await service._commit(
        AcquireRequest(rid="r-0", consumer="alice", allow_duplicate=True), "r-0"
    )
    assert duplicate is not None and duplicate.token != first.token
    assert len(await service.control.holdings("r-0")) == 2
    await pool.release(first)
    await pool.release(duplicate)


async def test_allocator_uses_shared_sql_affinity(global_pool_factory, monkeypatch):
    pool = await global_pool_factory(affinity_weight=10)
    _execute(
        pool,
        "INSERT INTO affinity_stats "
        "(pool, affinity_key, rid, score, last_used_at, version) "
        "VALUES (?, 'shared', 'r-0', 5, 1, 1), "
        "(?, 'shared', 'r-1', 1, 1, 1)",
        (pool.name, pool.name),
    )
    pool._lease.affinity["shared"] = {"r-1": 100.0}
    candidates = [await pool.storage.get(pool.name, rid) for rid in ("r-0", "r-1")]
    candidates = [candidate for candidate in candidates if candidate is not None]
    scores = await pool._lease._affinity_scores(
        "shared", candidates, control=True
    )
    assert scores == {"r-0": 1.0, "r-1": 0.2}

    captured: dict[str, float] = {}
    original = pool._allocator.rank_and_pick

    def choose_first(candidates, ctx):
        captured.update(ctx.affinity_scores or {})
        ranked, _ = original(candidates, ctx)
        return ranked, ranked[0][0]

    monkeypatch.setattr(pool._allocator, "rank_and_pick", choose_first)
    lease = await pool.acquire(AcquireRequest(consumer="alice", affinity="shared"))
    assert lease.rid == "r-0"
    assert captured["r-0"] > captured["r-1"]
    await pool.release(lease)


async def test_affinity_read_failure_logs_fallback_without_bypassing_sql(
    global_pool_factory, monkeypatch, caplog
):
    pool = await global_pool_factory(max_leases_per_consumer=1, affinity_weight=10)
    first = await pool.acquire(AcquireRequest(rid="r-0", consumer="alice"))
    pool._lease.affinity["shared"] = {"r-1": 1.0}

    async def unavailable(*args, **kwargs):
        raise BackendUnavailable("affinity read unavailable")

    monkeypatch.setattr(pool._lease.control.store, "list_affinity_stats", unavailable)
    with caplog.at_level(logging.WARNING, logger="purser"):
        with pytest.raises(PoolExhausted):
            await pool.acquire(
                AcquireRequest(consumer="alice", affinity="shared", timeout=0)
            )

    assert "falling back to local hints" in caplog.text
    assert [item["token"] for item in await pool._lease.control.holdings()] == [
        first.token
    ]
    await pool.release(first)


@pytest.mark.parametrize("status", ["prepared", "active", "releasing"])
async def test_preemption_selects_sql_holding_without_local_lease(
    global_pool_factory, status
):
    pool = await global_pool_factory(n=1, preemptible=True, preempt_threshold=5)
    low = await pool.acquire(AcquireRequest(consumer="low", priority=1))
    pool._leases.unregister(low.token)
    pool._lease.consumer_holds.pop("low", None)
    _execute(
        pool,
        "UPDATE consumer_holdings SET status = ? WHERE pool = ? AND token = ?",
        (status, pool.name, low.token),
    )
    assert pool._leases.active() == []

    high = await pool.acquire(AcquireRequest(consumer="high", priority=10))

    assert high.token != low.token
    assert _holding(pool, low.token)["status"] == "revoked"
    revoke = pool.storage._conn.execute(
        "SELECT COUNT(*) FROM operation_intents WHERE pool = ? "
        "AND operation = 'revoke' AND request_json LIKE ?",
        (pool.name, f'%"{low.token}"%'),
    ).fetchone()[0]
    assert revoke == 1
    await pool.release(high)


async def test_lowering_consumer_cap_does_not_revoke_existing_leases(
    global_pool_factory,
):
    pool = await global_pool_factory(max_leases_per_consumer=2)
    first = await pool.acquire(AcquireRequest(consumer="alice"))
    second = await pool.acquire(AcquireRequest(consumer="alice"))

    pool.reconfigure(max_leases_per_consumer=1)

    assert await pool.renew(first) > 0
    assert await pool.renew(second) > 0
    assert {item["status"] for item in await pool._lease.control.holdings()} == {
        "active"
    }
    with pytest.raises(PoolExhausted):
        await pool.acquire(AcquireRequest(consumer="alice", timeout=0))
    await pool.release(first)
    await pool.release(second)


async def test_delete_pool_checks_sql_holdings_when_projection_is_missing(
    global_pool_factory, monkeypatch
):
    pool = await global_pool_factory(n=1)
    lease = await pool.acquire(AcquireRequest(consumer="alice"))

    async def missing_projection(*args, **kwargs):
        return []

    monkeypatch.setattr(pool._coordination, "active", missing_projection)
    with pytest.raises(BadState, match="active lease"):
        await pool.purser.delete_pool(pool.name, force=True)
    await pool.release(lease)
    removed = await pool.purser.delete_pool(pool.name, force=True)
    assert removed["pool"] == pool.name
