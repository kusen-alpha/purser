"""``lease.ban`` retires a resource; lifecycle syntax follows its facade."""

from __future__ import annotations

import inspect

import pytest
from conftest import FakeChecker, seed

from purser import AcquireRequest, Lease, SyncLease, SyncPurser, UsageOutcome
from purser.core.resource import ResourceState


async def test_lease_methods_are_awaitable_on_the_async_facade():
    for name in ("mark_used", "expired", "renew", "release", "ban"):
        assert inspect.iscoroutinefunction(getattr(Lease, name)), name


def test_lease_methods_are_blocking_on_the_sync_facade():
    for name in ("mark_used", "expired", "renew", "release", "ban"):
        assert not inspect.iscoroutinefunction(getattr(SyncLease, name)), name


async def test_ban_reports_usage_and_retires_the_resource(purser, make_pool):
    pool = (await make_pool())
    [rid] = await seed(pool, n=1)
    lease = await pool.acquire(AcquireRequest(consumer="c", use_limit=5))
    await lease.mark_used(2)

    assert await lease.ban(reason="hard failure") is True
    resource = await pool.require(rid)
    assert resource.state is ResourceState.BANNED
    assert resource.used_count == 2

    # A second ban is idempotent and reports that nothing was retired.
    assert await lease.ban(reason="again") is False


async def test_ban_revokes_other_live_leases_of_the_resource(purser, make_pool):
    pool = (await make_pool())
    await pool.upsert(
        [{"id": "r1", "host": "127.0.0.1", "port": 8080, "max_slots": 2}],
        import_validate="on_import",
    )
    first = await pool.acquire(AcquireRequest(consumer="a", timeout=5))
    second = await pool.acquire(AcquireRequest(consumer="b", timeout=5))
    rid = "r1"
    assert first.rid == second.rid == rid

    assert await first.ban(reason="hard failure") is True
    assert await pool.leases(rid) == []
    # The revoked lease still releases idempotently.
    assert await second.release() is True


async def test_pool_ban_matches_the_lease_verb(purser, make_pool):
    pool = (await make_pool())
    [rid] = await seed(pool, n=1)
    lease = await pool.acquire(AcquireRequest(consumer="c"))

    assert await pool.ban(lease, reason="operator decision") is True
    assert (await pool.require(rid)).state is ResourceState.BANNED
    assert await pool.ban(lease, reason="duplicate") is False


async def test_ban_on_stateless_lease_retires_without_slots(purser, make_pool):
    pool = (await make_pool(acquire_mode="stateless"))
    [rid] = await seed(pool, n=1)
    lease = await pool.acquire(AcquireRequest(consumer="c"))

    assert await lease.ban(reason="hard failure") is True
    assert (await pool.require(rid)).state is ResourceState.BANNED


def test_sync_facade_ban_and_idempotent_release():
    with SyncPurser(maintenance_enabled=False) as ps:
        ps.register_adapter(FakeChecker())
        pool = ps.create_pool("p", "fakecheck")
        pool.upsert(
            [
                {"id": "r1", "host": "127.0.0.1", "port": 8080},
                {"id": "r2", "host": "127.0.0.1", "port": 8081},
            ],
            import_validate="on_import",
        )
        lease = pool.acquire(timeout=5)
        lease.mark_used()
        rid = lease.rid
        assert lease.ban(reason="sync hard failure") is True
        assert pool.require(rid).state is ResourceState.BANNED

        other = pool.acquire(timeout=5)
        assert other.release() is True
        assert other.release() is True


@pytest.mark.parametrize("outcome", [UsageOutcome.OK, "timeout"])
async def test_release_after_release_is_idempotent(purser, make_pool, outcome):
    pool = (await make_pool())
    await seed(pool, n=1)
    lease = await pool.acquire(AcquireRequest(consumer="c"))

    assert await lease.release(outcome=outcome) is True
    assert await lease.release() is True
