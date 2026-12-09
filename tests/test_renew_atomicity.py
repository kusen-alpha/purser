"""P1-6: atomic lease renewal and an explicit clock authority for liveness."""

from __future__ import annotations

import asyncio
import time

import fakeredis
import pytest

from purser.backends.coordination import RedisCoordination
from purser.core.resource import Lease


def _redis() -> RedisCoordination:
    server = fakeredis.FakeServer()
    return RedisCoordination(client=fakeredis.aioredis.FakeRedis(server=server))


def _lease(rid: str = "r1", token: str = "t1", *, expires_in: float = 60.0) -> Lease:
    now = time.time()
    return Lease(
        token=token,
        pool="p",
        rid=rid,
        consumer="c",
        started_at=now,
        expires_at=now + expires_in,
    )


async def test_register_uses_one_atomic_write(monkeypatch):
    coord = _redis()
    try:
        lease = _lease()

        async def forbidden(*_args, **_kwargs):
            raise AssertionError("registration must not issue partial writes")

        for method in ("hset", "sadd", "pexpire"):
            monkeypatch.setattr(coord._client, method, forbidden, raising=False)

        await coord.register_lease("p", lease)
        assert await coord.get_lease("p", lease.token) is not None
        assert [item.token for item in await coord.leases_for("p", "r1")] == [
            lease.token
        ]
        assert await coord._client.smembers(coord._ids_key("p")) == {b"r1"}
    finally:
        await coord.close()


async def test_short_lease_expiry_does_not_remove_long_lease(monkeypatch):
    coord = _redis()
    try:
        long = _lease(token="long", expires_in=60.0)
        short = _lease(token="short", expires_in=60.0)
        monkeypatch.setattr(
            coord,
            "_lease_ttl",
            lambda lease: 1 if lease.token == short.token else 60,
        )
        await coord.register_lease("p", long)
        await coord.register_lease("p", short)

        await asyncio.sleep(1.1)

        assert await coord.get_lease("p", long.token) is not None
        assert await coord.get_lease("p", short.token) is None
        assert [lease.token for lease in await coord.leases_for("p", "r1")] == [
            long.token
        ]
        assert [lease.token for lease in await coord.active("p")] == [long.token]
    finally:
        await coord.close()


async def test_expired_token_unregister_does_not_remove_live_lease():
    coord = _redis()
    try:
        expired = _lease(token="expired", expires_in=60.0)
        live = _lease(token="live", expires_in=60.0)
        await coord.register_lease("p", expired)
        await coord.register_lease("p", live)
        await coord._client.delete(coord._lease_expiry_key("p", expired.token))

        assert await coord.unregister_lease("p", expired.token) is None
        assert await coord.get_lease("p", live.token) is not None
        assert [lease.token for lease in await coord.leases_for("p", "r1")] == [
            live.token
        ]
    finally:
        await coord.close()


async def test_renew_refuses_to_resurrect_a_released_lease(monkeypatch):
    coord = _redis()
    try:
        lease = _lease()
        await coord.register_lease("p", lease)
        real_eval = coord._client.eval
        released = False

        async def racing_eval(script, numkeys, *args):
            nonlocal released
            if not released and coord._lease_expiry_key("p", lease.token) in args:
                released = True
                await coord.unregister_lease("p", lease.token)
            return await real_eval(script, numkeys, *args)

        monkeypatch.setattr(coord._client, "eval", racing_eval, raising=False)

        assert await coord.renew_lease("p", "r1", lease.token, time.time() + 60) is False
        assert await coord.get_lease("p", lease.token) is None
        assert await coord.leases_for("p", "r1") == []
    finally:
        await coord.close()


async def test_renew_preserves_concurrent_usage_updates(monkeypatch):
    coord = _redis()
    try:
        lease = _lease()
        await coord.register_lease("p", lease)
        real_eval = coord._client.eval
        injected = False

        async def update_before_renew(script, numkeys, *args):
            nonlocal injected
            if not injected and coord._lease_expiry_key("p", lease.token) in args:
                injected = True
                key = coord._lease_key("p", "r1")
                raw = await coord._client.hget(key, lease.token)
                import json

                current = json.loads(raw.decode())
                current["used"] = 9
                current["outcome"] = "banned"
                await coord._client.hset(
                    key, lease.token, json.dumps(current)
                )
            return await real_eval(script, numkeys, *args)

        monkeypatch.setattr(coord._client, "eval", update_before_renew, raising=False)
        assert await coord.renew_lease("p", "r1", lease.token, time.time() + 30)
        stored = await coord.get_lease("p", lease.token)
        assert stored is not None
        assert stored.used == 9
        assert stored.outcome.value == "banned"
    finally:
        await coord.close()


async def test_renew_never_shortens_existing_expiry():
    coord = _redis()
    try:
        lease = _lease()
        await coord.register_lease("p", lease)
        later = time.time() + 120
        earlier = time.time() + 30
        assert await coord.renew_lease("p", "r1", lease.token, later)
        assert await coord.renew_lease("p", "r1", lease.token, earlier)
        stored = await coord.get_lease("p", lease.token)
        assert stored is not None and stored.expires_at == later
        marker_ttl = await coord._client.pttl(coord._lease_expiry_key("p", lease.token))
        assert marker_ttl > 60_000
    finally:
        await coord.close()


async def test_renew_updates_without_hset(monkeypatch):
    coord = _redis()
    try:
        lease = _lease()
        await coord.register_lease("p", lease)

        async def forbidden(*_a, **_k):
            raise AssertionError("renew must not issue a bare HSET")

        monkeypatch.setattr(coord._client, "hset", forbidden, raising=False)
        expires_at = time.time() + 120
        assert await coord.renew_lease("p", "r1", lease.token, expires_at) is True

        stored = await coord.get_lease("p", lease.token)
        assert stored is not None
        assert stored.expires_at == pytest.approx(expires_at, abs=0.001)
    finally:
        await coord.close()
