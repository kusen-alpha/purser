"""Remaining real paths: required_tag, affinity, windows, generate, revoke."""

from __future__ import annotations

import base64
from datetime import datetime, timezone

import pytest
from conftest import seed

from purser.core.resource import AcquireRequest, Resource
from purser.core.state import ResourceState
from purser.crypto import SecretCodec
from purser.errors import PoolExhausted


async def test_required_tag_hard_constraint(make_pool):
    pool = (await make_pool())
    await pool.upsert(
        [
            {"id": "us", "host": "1.1.1.1", "port": 1, "tags": ["US"]},
            {"id": "eu", "host": "2.2.2.2", "port": 2, "tags": ["EU"]},
        ],
        import_validate="on_import",
    )
    with pytest.raises(PoolExhausted):
        await pool.acquire(AcquireRequest(required_tag="ASIA", timeout=0.05))
    lease = await pool.acquire(AcquireRequest(required_tag="US", timeout=2.0))
    assert lease.rid == "us"
    await pool.release(lease)


async def test_affinity_records_and_normalises(make_pool):
    pool = (await make_pool(affinity_weight=1.0))
    ids = await seed(pool, n=2)
    lease = await pool.acquire(AcquireRequest(consumer="c", timeout=2.0))
    assert lease.rid in ids
    assert pool._lease.affinity["c"].get(lease.rid, 0) >= 1
    candidates = [await pool.get(rid) for rid in ids]
    scores = await pool._lease._affinity_scores("c", candidates)
    assert scores[lease.rid] == 1.0
    await pool.release(lease)


async def test_schedule_open_uses_pool_timezone(make_pool):
    pool = (await make_pool(timezone="Asia/Shanghai"))
    resource = Resource(
        id="r", kind="k", payload={}, schedule_window=("09:00", "17:00")
    )
    morning = datetime(2026, 1, 1, 1, tzinfo=timezone.utc).timestamp()
    evening = datetime(2026, 1, 1, 10, tzinfo=timezone.utc).timestamp()
    assert pool._schedule_open(resource, morning) is True
    assert pool._schedule_open(resource, evening) is False
    resource.schedule_window = None
    assert pool._schedule_open(resource, evening) is True


async def test_schedule_open_overnight_across_dst(make_pool):
    pool = (await make_pool(timezone="America/New_York"))
    resource = Resource(
        id="r", kind="k", payload={}, schedule_window=("22:00", "06:00")
    )
    before_midnight = datetime(2026, 7, 1, 3, tzinfo=timezone.utc).timestamp()
    at_end = datetime(2026, 7, 1, 10, tzinfo=timezone.utc).timestamp()
    after_end = datetime(2026, 7, 1, 11, tzinfo=timezone.utc).timestamp()
    assert pool._schedule_open(resource, before_midnight) is True
    assert pool._schedule_open(resource, at_end) is True
    assert pool._schedule_open(resource, after_end) is False


async def test_pool_generate_builtin_path(make_pool):
    pool = (await make_pool())
    report = await pool.generate([{"id": "g1", "host": "1.1.1.1", "port": 1}])
    assert report.imported == 1
    res = await pool.get("g1")
    assert res is not None and res.state is ResourceState.IDLE  # on_import


async def test_force_revoke_specific_token(make_pool):
    pool = (await make_pool(max_slots=2))
    [rid] = await seed(pool, n=1)
    first = await pool.acquire(AcquireRequest(consumer="a", timeout=2.0))
    second = await pool.acquire(AcquireRequest(consumer="b", timeout=2.0))
    assert first.token != second.token
    revoked = await pool.admin.force_revoke(
        rid, operator="ops", reason="kick", token=first.token
    )
    assert revoked.token == first.token
    res = await pool.get(rid)
    assert res is not None and res.slots.used_slots == 1
    await pool.release(second)
    res = await pool.get(rid)
    assert res is not None and res.slots.used_slots == 0


def test_secret_codec_base64_env(monkeypatch):
    key = b"k" * 32
    monkeypatch.setenv("PURSER_SECRET_KEY", base64.b64encode(key).decode("ascii"))
    codec = SecretCodec()
    assert codec.key == key
