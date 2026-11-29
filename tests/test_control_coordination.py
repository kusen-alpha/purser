from __future__ import annotations

import json

import fakeredis
import pytest
from redis.exceptions import RedisError

from purser.backends.coordination import RedisCoordination
from purser.errors import BackendUnavailable


@pytest.fixture
async def redis_coordination(monkeypatch):
    monkeypatch.setattr(
        "purser.backends.coordination.time.time", lambda: 1_700_000_000.0
    )
    client = fakeredis.aioredis.FakeRedis()
    coordination = RedisCoordination(client=client)
    yield coordination, client
    await client.aclose()


def _holding(token: str = "token-1", **changes) -> dict[str, object]:
    holding: dict[str, object] = {
        "token": token,
        "intent_id": "intent-1",
        "rid": "resource-1",
        "status": "prepared",
        "fence": 7,
        "owner_generation": 3,
        "expires_at": 1_700_000_100.0,
    }
    holding.update(changes)
    return holding


async def test_prepare_is_idempotent_and_rejects_intent_conflicts(redis_coordination):
    coordination, client = redis_coordination
    holding = _holding(status="active")

    assert await coordination.prepare_control_lease("pool-a", holding)
    projection = await coordination.control_lease("pool-a", "token-1")
    assert projection == {
        "token": "token-1",
        "intent_id": "intent-1",
        "rid": "resource-1",
        "status": "prepared",
        "fence": "7",
        "owner_generation": "3",
        "expires_at": "1700000100.0",
    }

    replay = _holding(
        rid="other-resource",
        fence=99,
        owner_generation=4,
        expires_at=1_700_000_200.0,
    )
    assert await coordination.prepare_control_lease("pool-a", replay)
    assert await coordination.control_lease("pool-a", "token-1") == projection

    conflict = _holding(intent_id="intent-2")
    assert not await coordination.prepare_control_lease("pool-a", conflict)
    assert await coordination.control_lease("pool-a", "token-1") == projection
    assert await client.ttl("purser:cp:v2:{pool-a}:lease:token-1") > 0


async def test_prepare_accepts_resource_fence(redis_coordination):
    coordination, _ = redis_coordination
    holding = _holding()
    holding["resource_fence"] = holding.pop("fence")

    assert await coordination.prepare_control_lease("pool-a", holding)
    projection = await coordination.control_lease("pool-a", "token-1")
    assert projection is not None
    assert projection["fence"] == "7"


@pytest.mark.parametrize(
    "overrides",
    [
        {"token": "other-token"},
        {"intent_id": "other-intent"},
        {"fence": 8},
        {"owner_generation": 4},
    ],
)
async def test_confirm_rejects_mismatched_owner(redis_coordination, overrides):
    coordination, _ = redis_coordination
    holding = _holding()
    assert await coordination.prepare_control_lease("pool-a", holding)
    before = await coordination.control_lease("pool-a", "token-1")
    args = {
        "token": holding["token"],
        "intent_id": holding["intent_id"],
        "fence": holding["fence"],
        "owner_generation": holding["owner_generation"],
        "expires_at": holding["expires_at"],
    }
    args.update(overrides)

    assert not await coordination.confirm_control_lease("pool-a", **args)
    assert await coordination.control_lease("pool-a", "token-1") == before


async def test_confirm_activates_without_shortening_expiry(redis_coordination):
    coordination, _ = redis_coordination
    holding = _holding()
    assert await coordination.prepare_control_lease("pool-a", holding)

    assert await coordination.confirm_control_lease(
        "pool-a", "token-1", "intent-1", 7, 3, 1_700_000_090.0
    )
    projection = await coordination.control_lease("pool-a", "token-1")
    assert projection is not None
    assert projection["status"] == "active"
    assert projection["expires_at"] == "1700000100.0"
    assert not await coordination.confirm_control_lease(
        "pool-a", "token-1", "intent-1", 7, 3, 1_700_000_200.0
    )


async def test_confirm_assigns_fence_after_sql_allocation(redis_coordination):
    coordination, _ = redis_coordination
    assert await coordination.prepare_control_lease(
        "pool-a", _holding(fence=0, owner_generation=3)
    )

    assert await coordination.confirm_control_lease(
        "pool-a", "token-1", "intent-1", 9, 3, 1_700_000_100.0
    )
    projection = await coordination.control_lease("pool-a", "token-1")
    assert projection is not None
    assert projection["status"] == "active"
    assert projection["fence"] == "9"


async def test_renew_requires_active_matching_owner_and_is_monotonic(redis_coordination):
    coordination, _ = redis_coordination
    assert await coordination.prepare_control_lease("pool-a", _holding())
    assert not await coordination.renew_control_lease(
        "pool-a", "token-1", 7, 3, 1_700_000_200.0
    )
    assert await coordination.confirm_control_lease(
        "pool-a", "token-1", "intent-1", 7, 3, 1_700_000_100.0
    )

    assert await coordination.renew_control_lease(
        "pool-a", "token-1", 7, 3, 1_700_000_090.0
    )
    projection = await coordination.control_lease("pool-a", "token-1")
    assert projection is not None
    assert projection["expires_at"] == "1700000100.0"

    assert await coordination.renew_control_lease(
        "pool-a", "token-1", 7, 3, 1_700_000_200.0
    )
    assert not await coordination.renew_control_lease(
        "pool-a", "token-1", 8, 3, 1_700_000_300.0
    )
    assert not await coordination.renew_control_lease(
        "pool-a", "token-1", 7, 4, 1_700_000_300.0
    )
    projection = await coordination.control_lease("pool-a", "token-1")
    assert projection is not None
    assert projection["expires_at"] == "1700000200.0"


async def test_unregister_rejects_stale_fence_and_is_idempotent(redis_coordination):
    coordination, _ = redis_coordination
    assert await coordination.prepare_control_lease("pool-a", _holding())

    assert not await coordination.unregister_control_lease("pool-a", "token-1", 6)
    assert await coordination.control_lease("pool-a", "token-1") is not None
    assert await coordination.unregister_control_lease("pool-a", "token-1", 7)
    assert await coordination.control_lease("pool-a", "token-1") is None
    assert await coordination.unregister_control_lease("pool-a", "token-1", 7)
    assert not await coordination.renew_control_lease(
        "pool-a", "token-1", 7, 3, 1_700_000_200.0
    )


async def test_unregister_checks_projected_token(redis_coordination):
    coordination, client = redis_coordination
    key = "purser:cp:v2:{pool-a}:lease:token-1"
    assert await coordination.prepare_control_lease("pool-a", _holding())
    await client.hset(key, "token", "other-token")

    assert not await coordination.unregister_control_lease("pool-a", "token-1", 7)
    assert await client.exists(key)


async def test_rebuild_restores_missing_holding_and_preserves_owner_fields(
    redis_coordination,
):
    coordination, _ = redis_coordination
    durable = _holding(status="active", expires_at=1_700_000_200.0)
    durable["resource_fence"] = durable.pop("fence")

    assert await coordination.rebuild_control_lease("pool-a", durable)
    projection = await coordination.control_lease("pool-a", "token-1")
    assert projection is not None
    assert projection["status"] == "active"
    assert projection["expires_at"] == "1700000200.0"

    replay = _holding(
        rid="changed-resource",
        fence=7,
        owner_generation=99,
        status="prepared",
        expires_at=1_700_000_300.0,
    )
    assert await coordination.rebuild_control_lease("pool-a", replay)
    projection = await coordination.control_lease("pool-a", "token-1")
    assert projection is not None
    assert projection["rid"] == "resource-1"
    assert projection["owner_generation"] == "3"
    assert projection["status"] == "prepared"
    assert projection["expires_at"] == "1700000300.0"


async def test_rebuild_assigns_fence_to_prepared_projection(redis_coordination):
    coordination, _ = redis_coordination
    assert await coordination.prepare_control_lease("pool-a", _holding(fence=0))
    durable = _holding(status="active", fence=11)

    assert await coordination.rebuild_control_lease("pool-a", durable)
    projection = await coordination.control_lease("pool-a", "token-1")
    assert projection is not None
    assert projection["status"] == "active"
    assert projection["fence"] == "11"


async def test_rebuild_does_not_replace_conflicting_holding(redis_coordination):
    coordination, _ = redis_coordination
    assert await coordination.prepare_control_lease("pool-a", _holding())
    before = await coordination.control_lease("pool-a", "token-1")

    assert not await coordination.rebuild_control_lease(
        "pool-a", _holding(intent_id="other-intent", status="active")
    )
    assert not await coordination.rebuild_control_lease(
        "pool-a", _holding(fence=8, status="active")
    )
    assert await coordination.control_lease("pool-a", "token-1") == before
    assert not await coordination.rebuild_control_lease(
        "pool-a", _holding(token="released", status="released")
    )
    assert await coordination.control_lease("pool-a", "released") is None


async def test_control_ttl_tracks_logical_expiry_with_cleanup_grace(
    redis_coordination, monkeypatch
):
    coordination, client = redis_coordination
    now = 1_700_000_000.0
    monkeypatch.setattr("purser.backends.coordination.time.time", lambda: now)
    key = "purser:cp:v2:{pool-a}:lease:token-1"

    assert await coordination.prepare_control_lease("pool-a", _holding())
    assert 104_000 <= await client.pttl(key) <= 105_000
    assert await coordination.confirm_control_lease(
        "pool-a", "token-1", "intent-1", 7, 3, now + 200
    )
    assert 204_000 <= await client.pttl(key) <= 205_000
    assert await coordination.renew_control_lease(
        "pool-a", "token-1", 7, 3, now + 100
    )
    assert 204_000 <= await client.pttl(key) <= 205_000


async def test_publish_uses_v2_pool_channel_and_json(redis_coordination):
    coordination, client = redis_coordination
    channel = "purser:cp:v2:{pool-a}:wake"
    pubsub = client.pubsub()
    await pubsub.subscribe(channel)
    try:
        subscribed = await pubsub.get_message(timeout=1)
        assert subscribed is not None and subscribed["type"] == "subscribe"

        message = {"type": "holding.changed", "token": "token-1"}
        await coordination.publish_control("pool-a", "wake", message)
        published = await pubsub.get_message(timeout=1)
        assert published is not None and published["type"] == "message"
        assert published["channel"] == channel.encode()
        assert json.loads(published["data"]) == message
    finally:
        await pubsub.aclose()


async def test_publish_wraps_redis_failure(redis_coordination, monkeypatch):
    coordination, client = redis_coordination

    async def fail_publish(*args, **kwargs):
        raise RedisError("injected outage")

    monkeypatch.setattr(client, "publish", fail_publish)
    with pytest.raises(BackendUnavailable, match="injected outage"):
        await coordination.publish_control("pool-a", "wake", {"type": "test"})


async def test_control_lease_missing_returns_none(redis_coordination):
    coordination, _ = redis_coordination
    assert await coordination.control_lease("pool-a", "missing") is None
