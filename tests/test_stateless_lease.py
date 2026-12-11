"""Stateless borrows return :class:`StatelessLease` with placeholder semantics."""

from __future__ import annotations

import pytest
from conftest import seed

from purser import AcquireRequest, Lease, StatelessLease, UsageOutcome
from purser.errors import LeaseLimitReached


async def _slots(pool, rid: str) -> int:
    resource = await pool.storage.get(pool.name, rid)
    assert resource is not None
    return resource.slots.used_slots


async def test_stateless_mode_returns_stateless_lease(make_pool):
    pool = (await make_pool(acquire_mode="stateless"))
    [rid] = await seed(pool, n=1)

    lease = await pool.acquire(AcquireRequest(consumer="c"))

    assert type(lease) is StatelessLease
    assert isinstance(lease, Lease)
    assert lease.tracked is False
    assert lease.rid == rid
    await pool.release(lease)


async def test_lease_mode_returns_plain_lease(make_pool):
    pool = (await make_pool(acquire_mode="lease"))
    await seed(pool, n=1)

    lease = await pool.acquire(AcquireRequest(consumer="c"))

    assert type(lease) is Lease
    assert lease.tracked is True
    await pool.release(lease)


async def test_stateless_renew_is_local_only(make_pool, monkeypatch):
    pool = (await make_pool(acquire_mode="stateless"))
    [rid] = await seed(pool, n=1)
    renewals: list[str] = []

    async def on_renew(resource, lease):
        renewals.append(lease.token)

    async def no_coordination_renew(*args, **kwargs):
        raise AssertionError("stateless renew must not touch coordination")

    monkeypatch.setattr(pool.adapter, "on_renew", on_renew)
    monkeypatch.setattr(
        pool._lease.ctx.coordination, "renew_lease", no_coordination_renew
    )

    lease = await pool.acquire(AcquireRequest(consumer="c"))
    lease.expires_at = 0.0

    renewed_until = await pool.renew(lease, used=1)

    assert renewed_until > 0.0
    assert renewals == [lease.token]
    assert lease.expires_at == renewed_until
    assert await _slots(pool, rid) == 0
    assert pool._lease.ctx.leases.get(lease.token) is None
    await pool.release(lease)


async def test_stateless_release_reports_feedback_and_is_idempotent(make_pool):
    pool = (await make_pool(acquire_mode="stateless"))
    [rid] = await seed(pool, n=1)

    lease = await pool.acquire(AcquireRequest(consumer="c"))
    assert await pool.release(lease, outcome=UsageOutcome.TIMEOUT, used=2) is True

    resource = await pool.storage.get(pool.name, rid)
    assert resource is not None
    assert resource.used_count == 2
    assert lease.outcome is UsageOutcome.TIMEOUT
    assert await _slots(pool, rid) == 0
    assert lease.token not in pool._lease._stateless_leases

    assert await pool.release(lease, used=5) is True
    resource = await pool.storage.get(pool.name, rid)
    assert resource is not None
    assert resource.used_count == 2


async def test_stateless_renew_still_enforces_use_limit(make_pool):
    pool = (await make_pool(acquire_mode="stateless"))
    await seed(pool, n=1)

    lease = await pool.acquire(AcquireRequest(consumer="c", use_limit=1))

    assert await pool.renew(lease, used=1) > 0
    with pytest.raises(LeaseLimitReached):
        await pool.renew(lease, used=2)
    await pool.release(lease, used=1)


def test_remote_and_http_leases_read_tracked_flag():
    from purser.http.client import HttpLease
    from purser.local.client import RemoteLease

    data = {"token": "t", "pool": "p", "rid": "r"}
    assert RemoteLease(None, dict(data)).tracked is True
    assert RemoteLease(None, {**data, "tracked": False}).tracked is False

    assert HttpLease.from_dict(dict(data), "p").tracked is True
    assert HttpLease.from_dict({**data, "tracked": False}, "p").tracked is False


async def test_stateless_lease_lifecycle_is_bound(make_pool):
    pool = (await make_pool(acquire_mode="stateless"))
    [rid] = await seed(pool, n=1)

    lease = await pool.acquire(AcquireRequest(consumer="c"))
    assert await lease.renew() == lease.expires_at
    assert await lease.release(outcome="ok", used=1) is True

    assert await _slots(pool, rid) == 0
    assert await lease.release() is True


async def test_mark_used_counts_locally_and_enforces_use_limit(make_pool):
    pool = (await make_pool(acquire_mode="lease"))
    await seed(pool, n=1)
    lease = await pool.acquire(AcquireRequest(consumer="c", use_limit=2))

    assert await lease.mark_used() == 1
    assert await lease.mark_used() == 2
    with pytest.raises(LeaseLimitReached):
        await lease.mark_used()
    assert lease.used == 2
    with pytest.raises(ValueError):
        await lease.mark_used(-1)
    assert await pool.release(lease, used=lease.used) is True
