"""Transient lease / wake-up plane: memory and redis.

Leases, heartbeats and wake-ups live here and are rebuildable: losing them on
an abnormal restart only costs scheduling accuracy.  The redis implementation
uses hash keys per resource plus a token index and per-token expiry markers,
so cross-instance revoke and listing work without the blocking ``KEYS`` command.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import json
import logging
import time
import uuid
from collections.abc import AsyncIterator, Callable, Coroutine
from dataclasses import fields
from typing import TYPE_CHECKING, Any, ParamSpec, TypeVar

from purser.backends.base import Coordination
from purser.core.resource import Lease, UsageOutcome
from purser.errors import BackendUnavailable, BadConfig

if TYPE_CHECKING:
    from redis import asyncio as aioredis

logger = logging.getLogger(__name__)

_REDIS_ERROR: type[BaseException] | None = None


def _redis_error() -> type[BaseException]:
    """Import ``redis.exceptions.RedisError`` on first failure path."""

    global _REDIS_ERROR
    if _REDIS_ERROR is None:
        from redis.exceptions import RedisError

        _REDIS_ERROR = RedisError
    return _REDIS_ERROR


def _encode_lease(lease: Lease) -> str:
    # ``resource`` is a process-local typed snapshot and the bound lifecycle
    # callbacks close over the owning pool; neither belongs in coordination.
    return json.dumps(
        {
            item.name: getattr(lease, item.name)
            for item in fields(lease)
            if item.name
            not in ("payload", "resource", "_renew_fn", "_release_fn", "_ban_fn")
        }
    )


def _decode_lease(raw: str) -> Lease:
    item = json.loads(raw)
    item["token"] = item.get("token")
    item["outcome"] = UsageOutcome(item.get("outcome", UsageOutcome.OK))
    return Lease(**item)


_P = ParamSpec("_P")
_R = TypeVar("_R")

_RENEW_LUA = """
if redis.call('get', KEYS[1]) == ARGV[1] then
  return redis.call('pexpire', KEYS[1], ARGV[2])
end
return 0
"""

_REGISTER_LUA = """
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
redis.call('HSET', KEYS[2], ARGV[1], ARGV[3])
redis.call('SADD', KEYS[3], ARGV[3])
redis.call('PERSIST', KEYS[1])
redis.call('SET', KEYS[4], ARGV[3], 'PX', ARGV[4])
return 1
"""

_RENEW_LEASE_LUA = """
if redis.call('EXISTS', KEYS[2]) == 0 then return 0 end
local raw = redis.call('HGET', KEYS[1], ARGV[1])
if not raw then return 0 end
local lease = cjson.decode(raw)
local now = tonumber(ARGV[3])
local expires_at = math.max(tonumber(lease.expires_at), tonumber(ARGV[2]))
lease.expires_at = expires_at
lease.heartbeat_at = now
redis.call('HSET', KEYS[1], ARGV[1], cjson.encode(lease))
redis.call('PEXPIRE', KEYS[2], math.max(1, math.floor((expires_at - now) * 1000) + 5000))
return 1
"""

# KEYS: ids set, token -> rid hash, token expiry marker.  ARGV: token, prefix.
_UNREGISTER_LUA = """
local rid = redis.call('HGET', KEYS[2], ARGV[1])
if not rid then
  redis.call('DEL', KEYS[3])
  return nil
end
local lease_key = ARGV[2] .. rid
local raw = redis.call('HGET', lease_key, ARGV[1])
if redis.call('EXISTS', KEYS[3]) == 0 then
  redis.call('HDEL', lease_key, ARGV[1])
  redis.call('HDEL', KEYS[2], ARGV[1])
  if redis.call('HLEN', lease_key) == 0 then
    redis.call('SREM', KEYS[1], rid)
  end
  return nil
end
redis.call('HDEL', lease_key, ARGV[1])
redis.call('HDEL', KEYS[2], ARGV[1])
redis.call('DEL', KEYS[3])
if redis.call('HLEN', lease_key) == 0 then
  redis.call('SREM', KEYS[1], rid)
end
return raw
"""

# Control-plane v2 deliberately uses a namespace independent of the legacy
# lease keys.  Every key and channel retains the pool hash tag for Redis Cluster.
_CONTROL_PREFIX = "purser:cp:v2"

# ARGV: token, intent, rid, fence, owner generation, expires_at, TTL milliseconds.
_PREPARE_CONTROL_LUA = """
if redis.call('EXISTS', KEYS[1]) == 0 then
  redis.call('HSET', KEYS[1],
    'token', ARGV[1],
    'intent_id', ARGV[2],
    'rid', ARGV[3],
    'status', 'prepared',
    'fence', ARGV[4],
    'owner_generation', ARGV[5],
    'expires_at', ARGV[6])
  redis.call('PEXPIRE', KEYS[1], ARGV[7])
  return 1
end
if redis.call('HGET', KEYS[1], 'intent_id') == ARGV[2] then
  if redis.call('HGET', KEYS[1], 'status') == 'prepared'
    and redis.call('HGET', KEYS[1], 'fence') == '0' then
    local current = tonumber(redis.call('HGET', KEYS[1], 'expires_at'))
    local requested = tonumber(ARGV[6])
    redis.call('HSET', KEYS[1], 'owner_generation', ARGV[5])
    if requested > current then
      redis.call('HSET', KEYS[1], 'expires_at', ARGV[6])
      redis.call('PEXPIRE', KEYS[1], ARGV[7])
    end
  end
  return 1
end
return 0
"""

# ARGV: token, intent, fence, owner generation, expires_at, TTL milliseconds.
_CONFIRM_CONTROL_LUA = """
if redis.call('HGET', KEYS[1], 'token') ~= ARGV[1] then return 0 end
if redis.call('HGET', KEYS[1], 'intent_id') ~= ARGV[2] then return 0 end
local current_fence = redis.call('HGET', KEYS[1], 'fence')
if current_fence ~= ARGV[3] and current_fence ~= '0' then return 0 end
if redis.call('HGET', KEYS[1], 'owner_generation') ~= ARGV[4] then return 0 end
if redis.call('HGET', KEYS[1], 'status') ~= 'prepared' then return 0 end
local current = tonumber(redis.call('HGET', KEYS[1], 'expires_at'))
local requested = tonumber(ARGV[5])
redis.call('HSET', KEYS[1], 'status', 'active', 'fence', ARGV[3])
if requested > current then
  redis.call('HSET', KEYS[1], 'expires_at', ARGV[5])
  redis.call('PEXPIRE', KEYS[1], ARGV[6])
end
return 1
"""

# ARGV: token, fence, owner generation, expires_at, TTL milliseconds.
_RENEW_CONTROL_LUA = """
if redis.call('HGET', KEYS[1], 'token') ~= ARGV[1] then return 0 end
if redis.call('HGET', KEYS[1], 'fence') ~= ARGV[2] then return 0 end
if redis.call('HGET', KEYS[1], 'owner_generation') ~= ARGV[3] then return 0 end
if redis.call('HGET', KEYS[1], 'status') ~= 'active' then return 0 end
local current = tonumber(redis.call('HGET', KEYS[1], 'expires_at'))
local requested = tonumber(ARGV[4])
if requested > current then
  redis.call('HSET', KEYS[1], 'expires_at', ARGV[4])
  redis.call('PEXPIRE', KEYS[1], ARGV[5])
end
return 1
"""

# ARGV: token, fence.  Missing projections are already unregistered.
_UNREGISTER_CONTROL_LUA = """
if redis.call('EXISTS', KEYS[1]) == 0 then return 1 end
if redis.call('HGET', KEYS[1], 'token') ~= ARGV[1] then return 0 end
if redis.call('HGET', KEYS[1], 'fence') ~= ARGV[2] then return 0 end
redis.call('DEL', KEYS[1])
return 1
"""

# ARGV: token, intent, rid, fence, owner generation, status, expires_at, TTL ms.
_REBUILD_CONTROL_LUA = """
if redis.call('EXISTS', KEYS[1]) == 0 then
  redis.call('HSET', KEYS[1],
    'token', ARGV[1],
    'intent_id', ARGV[2],
    'rid', ARGV[3],
    'status', ARGV[6],
    'fence', ARGV[4],
    'owner_generation', ARGV[5],
    'expires_at', ARGV[7])
  redis.call('PEXPIRE', KEYS[1], ARGV[8])
  return 1
end
if redis.call('HGET', KEYS[1], 'token') ~= ARGV[1] then return 0 end
if redis.call('HGET', KEYS[1], 'intent_id') ~= ARGV[2] then return 0 end
local current_fence = redis.call('HGET', KEYS[1], 'fence')
if current_fence ~= ARGV[4] and current_fence ~= '0' then return 0 end
redis.call('HSET', KEYS[1], 'status', ARGV[6], 'fence', ARGV[4], 'expires_at', ARGV[7])
redis.call('PEXPIRE', KEYS[1], ARGV[8])
return 1
"""


def _fail_closed(
    fn: Callable[_P, Coroutine[Any, Any, _R]],
) -> Callable[_P, Coroutine[Any, Any, _R]]:
    @functools.wraps(fn)
    async def wrapper(*args: _P.args, **kwargs: _P.kwargs) -> _R:
        try:
            return await fn(*args, **kwargs)
        except Exception as exc:
            if isinstance(exc, _redis_error()):
                raise BackendUnavailable(f"redis error: {exc}") from exc
            raise

    return wrapper


class MemoryCoordination(Coordination):
    """In-process coordination.  Suitable for single-node deployments."""

    def __init__(self) -> None:
        self._by_token: dict[str, dict[str, str]] = {}      # pool -> token -> rid
        self._by_rid: dict[str, dict[str, dict[str, Lease]]] = {}  # pool -> rid -> token -> lease

    def _tokens(self, pool: str) -> dict[str, str]:
        return self._by_token.setdefault(pool, {})

    def _leases(self, pool: str, rid: str) -> dict[str, Lease]:
        return self._by_rid.setdefault(pool, {}).setdefault(rid, {})

    async def register_lease(self, pool: str, lease: Lease) -> None:
        self._tokens(pool)[lease.token] = lease.rid
        self._leases(pool, lease.rid)[lease.token] = lease

    async def unregister_lease(self, pool: str, token: str) -> Lease | None:
        rid = self._tokens(pool).pop(token, None)
        if rid is None:
            return None
        return self._leases(pool, rid).pop(token, None)

    async def get_lease(self, pool: str, token: str) -> Lease | None:
        rid = self._tokens(pool).get(token)
        if rid is None:
            return None
        return self._leases(pool, rid).get(token)

    async def leases_for(self, pool: str, rid: str) -> list[Lease]:
        return list(self._by_rid.get(pool, {}).get(rid, {}).values())

    async def renew_lease(
        self, pool: str, rid: str, token: str, expires_at: float
    ) -> bool:
        lease = self._leases(pool, rid).get(token)
        if lease is None:
            return False
        lease.expires_at = expires_at
        lease.heartbeat_at = time.time()
        return True

    async def active(self, pool: str) -> list[Lease]:
        out: list[Lease] = []
        for rid_leases in self._by_rid.get(pool, {}).values():
            out.extend(rid_leases.values())
        return out

    async def flush(self, pool: str) -> None:
        self._by_token.pop(pool, None)
        self._by_rid.pop(pool, None)

    async def close(self) -> None:
        return None


class RedisCoordination(Coordination):
    """Redis coordination: per-resource lease hashes plus a token index."""


    def __init__(
        self,
        client: aioredis.Redis | None = None,
        *,
        url: str | None = None,
        key_prefix: str = "purser",
    ) -> None:
        if client is None and url is None:
            raise BadConfig("RedisCoordination requires a client or url")

        from redis import asyncio as aioredis

        # Force RESP2 so the client also works against Redis < 6 servers that
        # do not speak HELLO/RESP3 (redis-py >= 8 negotiates RESP3 by default).
        self._client = client or aioredis.Redis.from_url(
            url,
            protocol=2,
            socket_connect_timeout=5.0,
            socket_timeout=5.0,
        )
        self.key_prefix = key_prefix
        self._leader_tokens: dict[str, str] = {}

    def _lease_key(self, pool: str, rid: str) -> str:
        return f"{self.key_prefix}:{{{pool}}}:lease:{rid}"

    def _ids_key(self, pool: str) -> str:
        return f"{self.key_prefix}:{{{pool}}}:leaseids"

    def _token_key(self, pool: str) -> str:
        return f"{self.key_prefix}:{{{pool}}}:leasetoken"

    def _lease_expiry_key(self, pool: str, token: str) -> str:
        return f"{self.key_prefix}:{{{pool}}}:leaseexpiry:{token}"

    def _control_key(self, pool: str, name: str) -> str:
        return f"{_CONTROL_PREFIX}:{{{pool}}}:{name}"

    def _control_lease_key(self, pool: str, token: str) -> str:
        return self._control_key(pool, f"lease:{token}")

    @staticmethod
    def _holding_fence(holding: dict[str, Any]) -> Any:
        if "fence" in holding:
            return holding["fence"]
        return holding["resource_fence"]

    @staticmethod
    def _control_ttl_ms(expires_at: float) -> int:
        # The projection may outlive its logical expiry by the same cleanup
        # grace as v1 leases; consumers still compare against ``expires_at``.
        return max(1, int((expires_at - time.time()) * 1000) + 5000)

    @_fail_closed
    async def prepare_control_lease(
        self, pool: str, holding: dict[str, Any]
    ) -> bool:
        """Atomically create a prepared projection, or replay its intent."""

        token = str(holding["token"])
        expires_at = float(holding["expires_at"])
        prepared = await self._client.eval(
            _PREPARE_CONTROL_LUA,
            1,
            self._control_lease_key(pool, token),
            token,
            str(holding["intent_id"]),
            str(holding["rid"]),
            str(self._holding_fence(holding)),
            str(holding["owner_generation"]),
            str(expires_at),
            self._control_ttl_ms(expires_at),
        )
        return bool(prepared)

    @_fail_closed
    async def confirm_control_lease(
        self,
        pool: str,
        token: str,
        intent_id: str,
        fence: int,
        owner_generation: int,
        expires_at: float,
    ) -> bool:
        """Activate only the matching prepared owner, never shortening expiry."""

        confirmed = await self._client.eval(
            _CONFIRM_CONTROL_LUA,
            1,
            self._control_lease_key(pool, token),
            token,
            intent_id,
            fence,
            owner_generation,
            expires_at,
            self._control_ttl_ms(expires_at),
        )
        return bool(confirmed)

    @_fail_closed
    async def renew_control_lease(
        self,
        pool: str,
        token: str,
        fence: int,
        owner_generation: int,
        expires_at: float,
    ) -> bool:
        """Extend only the matching active owner, never shortening expiry."""

        renewed = await self._client.eval(
            _RENEW_CONTROL_LUA,
            1,
            self._control_lease_key(pool, token),
            token,
            fence,
            owner_generation,
            expires_at,
            self._control_ttl_ms(expires_at),
        )
        return bool(renewed)

    @_fail_closed
    async def unregister_control_lease(
        self, pool: str, token: str, fence: int
    ) -> bool:
        """Remove a matching projection; SQL remains the release authority."""

        removed = await self._client.eval(
            _UNREGISTER_CONTROL_LUA,
            1,
            self._control_lease_key(pool, token),
            token,
            fence,
        )
        return bool(removed)

    @_fail_closed
    async def rebuild_control_lease(
        self, pool: str, holding: dict[str, Any]
    ) -> bool:
        """Restore a durable holding without replacing a conflicting owner."""

        status = str(holding["status"])
        if status not in ("prepared", "active"):
            return False
        token = str(holding["token"])
        expires_at = float(holding["expires_at"])
        rebuilt = await self._client.eval(
            _REBUILD_CONTROL_LUA,
            1,
            self._control_lease_key(pool, token),
            token,
            str(holding["intent_id"]),
            str(holding["rid"]),
            str(self._holding_fence(holding)),
            str(holding["owner_generation"]),
            status,
            str(expires_at),
            self._control_ttl_ms(expires_at),
        )
        return bool(rebuilt)

    @_fail_closed
    async def publish_control(
        self, pool: str, channel: str, message: dict[str, Any]
    ) -> None:
        """Publish a transient v2 notification for the pool."""

        await self._client.publish(
            self._control_key(pool, channel),
            json.dumps(message, separators=(",", ":")),
        )

    async def control_messages(
        self,
        pool: str,
        channel: str = "config",
        *,
        stop: asyncio.Event | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        """Subscribe to hints without ever treating their payload as authority."""

        pubsub = self._client.pubsub()
        key = self._control_key(pool, channel)
        await pubsub.subscribe(key)
        try:
            while stop is None or not stop.is_set():
                message = await pubsub.get_message(
                    ignore_subscribe_messages=True, timeout=0.0
                )
                if message is None:
                    if stop is None:
                        await asyncio.sleep(0.05)
                    else:
                        try:
                            await asyncio.wait_for(stop.wait(), timeout=0.05)
                        except asyncio.TimeoutError:
                            pass
                    continue
                if message.get("type") != "message":
                    continue
                try:
                    payload = json.loads(message["data"])
                except (TypeError, ValueError):
                    logger.warning("discarding malformed control hint on %s", key)
                    continue
                if isinstance(payload, dict):
                    yield payload
        finally:
            with contextlib.suppress(Exception):
                await pubsub.aclose()

    @_fail_closed
    async def control_lease(self, pool: str, token: str) -> dict[str, str] | None:
        """Read the raw v2 projection for diagnostics and recovery."""

        items = await self._client.hgetall(self._control_lease_key(pool, token))
        if not items:
            return None
        return {field.decode(): value.decode() for field, value in items.items()}

    @_fail_closed
    async def ping(self) -> bool:
        return bool(await self._client.ping())

    @_fail_closed
    async def try_leader(self, pool: str, name: str, ttl: float) -> bool:
        """SET NX lease per (pool, task): only one instance sweeps at a time."""

        key = f"{self.key_prefix}:{{{pool}}}:leader:{name}"
        token = self._leader_tokens.get(key)
        if token is None:
            token = uuid.uuid4().hex
            self._leader_tokens[key] = token
        ttl_ms = max(1, int(ttl * 1000))
        if await self._client.set(key, token, nx=True, px=ttl_ms):
            return True
        renewed = await self._client.eval(_RENEW_LUA, 1, key, token, ttl_ms)
        if renewed:
            return True
        # Another instance owns the lease; re-election happens on a later tick.
        return False

    @_fail_closed
    async def register_lease(self, pool: str, lease: Lease) -> None:
        await self._client.eval(
            _REGISTER_LUA,
            4,
            self._lease_key(pool, lease.rid),
            self._token_key(pool),
            self._ids_key(pool),
            self._lease_expiry_key(pool, lease.token),
            lease.token,
            _encode_lease(lease),
            lease.rid,
            self._lease_ttl(lease) * 1000,
        )

    @_fail_closed
    async def unregister_lease(self, pool: str, token: str) -> Lease | None:
        # Remove the token and its lease atomically.  Two concurrent removers
        # (release vs force_revoke, or two releases) must not both observe the
        # same lease: the storage slot is decremented only by the one that won.
        raw = await self._client.eval(
            _UNREGISTER_LUA,
            3,
            self._ids_key(pool),
            self._token_key(pool),
            self._lease_expiry_key(pool, token),
            token,
            f"{self.key_prefix}:{{{pool}}}:lease:",
        )
        return _decode_lease(raw.decode()) if raw else None

    @_fail_closed
    async def get_lease(self, pool: str, token: str) -> Lease | None:
        rid = await self._client.hget(self._token_key(pool), token)
        if not rid:
            return None
        if not await self._client.exists(self._lease_expiry_key(pool, token)):
            return None
        raw = await self._client.hget(self._lease_key(pool, rid.decode()), token)
        return _decode_lease(raw.decode()) if raw else None

    @_fail_closed
    async def leases_for(self, pool: str, rid: str) -> list[Lease]:
        key = self._lease_key(pool, rid)
        items = await self._client.hgetall(key)
        leases: list[Lease] = []
        expired: list[str] = []
        for token_raw, raw in items.items():
            token = token_raw.decode()
            if await self._client.exists(self._lease_expiry_key(pool, token)):
                leases.append(_decode_lease(raw.decode()))
            else:
                expired.append(token)
        if expired:
            await self._client.hdel(key, *expired)
        return leases

    @_fail_closed
    async def renew_lease(
        self, pool: str, rid: str, token: str, expires_at: float
    ) -> bool:
        now = time.time()
        renewed = await self._client.eval(
            _RENEW_LEASE_LUA,
            2,
            self._lease_key(pool, rid),
            self._lease_expiry_key(pool, token),
            token,
            expires_at,
            now,
        )
        return bool(renewed)

    @_fail_closed
    async def active(self, pool: str) -> list[Lease]:
        rids = await self._client.smembers(self._ids_key(pool))
        out: list[Lease] = []
        for rid_raw in rids:
            rid = rid_raw.decode()
            leases = await self.leases_for(pool, rid)
            if not leases:
                # Expired markers removed every lease: stop the ids set from
                # growing forever on churned resources.
                await self._client.srem(self._ids_key(pool), rid)
                continue
            out.extend(leases)
        # TTL expiry also leaves stale token -> rid entries: drop any token
        # whose marker or lease field is gone.
        stale = [
            token_raw
            for token_raw, rid_raw in (
                await self._client.hgetall(self._token_key(pool))
            ).items()
            if not await self._client.exists(
                self._lease_expiry_key(pool, token_raw.decode())
            )
            or not await self._client.hexists(
                self._lease_key(pool, rid_raw.decode()), token_raw
            )
        ]
        if stale:
            await self._client.hdel(self._token_key(pool), *stale)
        return out

    @_fail_closed
    async def flush(self, pool: str) -> None:
        rids = await self._client.smembers(self._ids_key(pool))
        tokens = await self._client.hgetall(self._token_key(pool))
        for rid in rids:
            await self._client.delete(self._lease_key(pool, rid.decode()))
        expiry_keys = [
            self._lease_expiry_key(pool, token.decode()) for token in tokens
        ]
        await self._client.delete(
            self._ids_key(pool), self._token_key(pool), *expiry_keys
        )

    @_fail_closed
    async def close(self) -> None:
        return None
