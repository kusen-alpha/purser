"""Opt-in bundle state: cross-pool reservations and fairness markers (v2).

This store is only constructed when ``bundle_mode="two_phase"`` or
``bundle_fairness`` is configured.  Plain leases and the per-pool
coordination plane never read these keys, so the default flow is untouched.
"""

from __future__ import annotations

import asyncio
import functools
import json
import time
import uuid
from collections.abc import Callable, Coroutine
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, ParamSpec, TypeVar

from purser.errors import BackendUnavailable, ConfigError

if TYPE_CHECKING:
    from redis import asyncio as aioredis

_REDIS_ERROR: type[BaseException] | None = None


def _redis_error() -> type[BaseException]:
    """Import ``redis.exceptions.RedisError`` on first failure path."""

    global _REDIS_ERROR
    if _REDIS_ERROR is None:
        from redis.exceptions import RedisError

        _REDIS_ERROR = RedisError
    return _REDIS_ERROR


@dataclass(frozen=True, slots=True)
class ReservationMember:
    """One member lease bookmarked on a bundle reservation."""

    pool: str
    rid: str
    token: str


@dataclass(slots=True)
class Reservation:
    """One bundle's cross-pool state on the coordination plane."""

    bundle_id: str
    consumer: str | None
    pools: tuple[str, ...] = ()
    status: str = "fair"  # "fair" | "assembling" | "committed"
    members: dict[str, ReservationMember] = field(default_factory=dict)
    expires_at: float = 0.0
    seq: int = 0
    owner: str = ""

    def active(self, now: float) -> bool:
        # Assembling counts too: a bundle mid-construction still claims its
        # consumer/pool quota, so concurrent admission cannot over-subscribe.
        return (
            self.status in ("fair", "committed", "assembling")
            and self.expires_at > now
        )


def _now() -> float:
    return time.time()


_P = ParamSpec("_P")
_R = TypeVar("_R")


def _fail_closed(
    fn: Callable[_P, Coroutine[Any, Any, _R]],
) -> Callable[_P, Coroutine[Any, Any, _R]]:
    @functools.wraps(fn)
    async def wrapper(*args: _P.args, **kwargs: _P.kwargs) -> _R:
        try:
            return await fn(*args, **kwargs)
        except Exception as exc:
            if isinstance(exc, _redis_error()):
                raise BackendUnavailable(f"bundle redis error: {exc}") from exc
            raise

    return wrapper


class BundleStore:
    """Reservation + fairness markers for opt-in bundle modes."""

    distributed: bool = False

    async def next_seq(self) -> int:
        raise NotImplementedError

    async def admit(
        self,
        bundle_id: str,
        consumer: str | None,
        pools: tuple[str, ...],
        ttl: float,
        *,
        owner: str | None = None,
    ) -> str:
        raise NotImplementedError

    async def try_admit(
        self,
        bundle_id: str,
        consumer: str | None,
        pools: tuple[str, ...],
        ttl: float,
        *,
        max_total: int | None,
        max_per_consumer: int | None,
        pool_limits: dict[str, int],
        owner: str | None = None,
    ) -> str | None:
        raise NotImplementedError

    async def begin_members(
        self, bundle_id: str, ttl: float, *, owner: str | None = None
    ) -> None:
        raise NotImplementedError

    async def add_member(
        self,
        bundle_id: str,
        member: ReservationMember,
        *,
        owner: str | None = None,
    ) -> None:
        raise NotImplementedError

    async def confirm(
        self, bundle_id: str, ttl: float, *, owner: str | None = None
    ) -> None:
        raise NotImplementedError

    async def get(self, bundle_id: str) -> Reservation | None:
        raise NotImplementedError

    async def active(self, now: float) -> list[Reservation]:
        raise NotImplementedError

    async def expired(self, now: float) -> list[Reservation]:
        raise NotImplementedError

    async def release(
        self, bundle_id: str, *, owner: str | None = None
    ) -> None:
        raise NotImplementedError

    async def refresh(
        self, bundle_id: str, ttl: float, *, owner: str | None = None
    ) -> None:
        raise NotImplementedError


class MemoryBundleStore(BundleStore):
    """In-process reservation store (single scheduler process)."""

    def __init__(self) -> None:
        self._reservations: dict[str, Reservation] = {}
        self._seq = 0
        self._admit_lock = asyncio.Lock()

    async def next_seq(self) -> int:
        self._seq += 1
        return self._seq

    async def admit(
        self,
        bundle_id: str,
        consumer: str | None,
        pools: tuple[str, ...],
        ttl: float,
        *,
        owner: str | None = None,
    ) -> str:
        async with self._admit_lock:
            existing = self._reservations.get(bundle_id)
            if existing is not None and existing.active(_now()):
                raise ConfigError(f"bundle id {bundle_id!r} is already in use")
            return self._put(bundle_id, consumer, pools, ttl, owner)

    async def try_admit(
        self,
        bundle_id: str,
        consumer: str | None,
        pools: tuple[str, ...],
        ttl: float,
        *,
        max_total: int | None,
        max_per_consumer: int | None,
        pool_limits: dict[str, int],
        owner: str | None = None,
    ) -> str | None:
        async with self._admit_lock:
            now = _now()
            existing = self._reservations.get(bundle_id)
            if existing is not None and existing.active(now):
                return "duplicate"
            total = 0
            by_consumer: dict[str, int] = {}
            by_pool: dict[str, int] = {}
            for res in self._reservations.values():
                if not res.active(now):
                    continue
                total += 1
                if res.consumer:
                    by_consumer[res.consumer] = by_consumer.get(res.consumer, 0) + 1
                for pool in res.pools:
                    by_pool[pool] = by_pool.get(pool, 0) + 1
            if max_total is not None and total + 1 > max_total:
                return "max_total"
            if (
                max_per_consumer is not None
                and consumer
                and by_consumer.get(consumer, 0) + 1 > max_per_consumer
            ):
                return "max_per_consumer"
            for pool, limit in pool_limits.items():
                if by_pool.get(pool, 0) + 1 > limit:
                    return f"per_pool_headroom:{pool}"
            self._put(bundle_id, consumer, pools, ttl, owner)
            return None

    def _put(
        self,
        bundle_id: str,
        consumer: str | None,
        pools: tuple[str, ...],
        ttl: float,
        owner: str | None = None,
    ) -> str:
        owner = owner or uuid.uuid4().hex
        existing = self._reservations.get(bundle_id)
        if existing is None:
            existing = Reservation(bundle_id=bundle_id, consumer=consumer, pools=pools)
            self._reservations[bundle_id] = existing
        existing.consumer = consumer
        existing.pools = pools
        existing.status = "fair"
        existing.members.clear()
        existing.expires_at = _now() + ttl
        existing.owner = owner
        return owner

    async def begin_members(
        self, bundle_id: str, ttl: float, *, owner: str | None = None
    ) -> None:
        res = self._require(bundle_id, owner)
        res.status = "assembling"
        res.members.clear()
        res.expires_at = _now() + ttl

    async def add_member(
        self,
        bundle_id: str,
        member: ReservationMember,
        *,
        owner: str | None = None,
    ) -> None:
        res = self._require(bundle_id, owner)
        res.members[member.pool] = member

    async def confirm(
        self, bundle_id: str, ttl: float, *, owner: str | None = None
    ) -> None:
        res = self._require(bundle_id, owner)
        res.status = "committed"
        res.expires_at = _now() + ttl

    async def get(self, bundle_id: str) -> Reservation | None:
        return self._reservations.get(bundle_id)

    async def active(self, now: float) -> list[Reservation]:
        return [res for res in self._reservations.values() if res.active(now)]

    async def expired(self, now: float) -> list[Reservation]:
        return [
            res for res in self._reservations.values() if res.expires_at <= now
        ]

    async def release(
        self, bundle_id: str, *, owner: str | None = None
    ) -> None:
        if owner is None:
            self._reservations.pop(bundle_id, None)
            return
        self._require(bundle_id, owner)
        self._reservations.pop(bundle_id, None)

    async def refresh(
        self, bundle_id: str, ttl: float, *, owner: str | None = None
    ) -> None:
        if owner is None:
            res = self._reservations.get(bundle_id)
        else:
            res = self._require(bundle_id, owner)
        if res is not None:
            res.expires_at = _now() + ttl

    def _require(self, bundle_id: str, owner: str | None = None) -> Reservation:
        res = self._reservations.get(bundle_id)
        if res is None:
            raise ConfigError(f"bundle {bundle_id!r} has no reservation")
        if owner is not None and res.owner != owner:
            raise ConfigError(f"bundle {bundle_id!r} marker generation changed")
        return res


_ADMIT_LUA = """
local now = tonumber(ARGV[1])
local ttl_ms = tonumber(ARGV[2])
local bundle_id = ARGV[3]
local consumer = ARGV[4]
local pools_json = ARGV[5]
local max_total = tonumber(ARGV[6])
local max_per_consumer = tonumber(ARGV[7])
local pool_limits = cjson.decode(ARGV[8])
local owner = ARGV[10]
if redis.call('EXISTS', KEYS[2]) == 1 then
  return 'duplicate'
end
if max_total or max_per_consumer or next(pool_limits) then
  local total = 0
  local by_consumer = {}
  local by_pool = {}
  local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '(' .. ARGV[1], '+inf')
  for _, id in ipairs(ids) do
    local meta_key = ARGV[9] .. id
    local status = redis.call('HGET', meta_key, 'status')
    if status == 'fair' or status == 'assembling' or status == 'committed' then
      total = total + 1
      local owner = redis.call('HGET', meta_key, 'consumer') or ''
      if owner ~= '' then
        by_consumer[owner] = (by_consumer[owner] or 0) + 1
      end
      local raw_pools = redis.call('HGET', meta_key, 'pools') or '[]'
      local ok, pools = pcall(cjson.decode, raw_pools)
      if ok then
        for _, pool in ipairs(pools) do
          by_pool[pool] = (by_pool[pool] or 0) + 1
        end
      end
    end
  end
  if max_total and total + 1 > max_total then
    return 'max_total'
  end
  if max_per_consumer and consumer ~= '' and
      (by_consumer[consumer] or 0) + 1 > max_per_consumer then
    return 'max_per_consumer'
  end
  for pool, limit in pairs(pool_limits) do
    if (by_pool[pool] or 0) + 1 > tonumber(limit) then
      return 'per_pool_headroom:' .. pool
    end
  end
end
redis.call('HSET', KEYS[2],
  'status', 'fair', 'consumer', consumer, 'pools', pools_json, 'owner', owner)
redis.call('ZADD', KEYS[1], now + ttl_ms / 1000, bundle_id)
redis.call('PEXPIRE', KEYS[2], ttl_ms)
return false
"""


_OWNER_CHECK_LUA = """
if ARGV[1] ~= '' and
    redis.call('HGET', KEYS[1], 'owner') ~= ARGV[1] then
  return 0
end
"""

_BEGIN_MEMBERS_LUA = _OWNER_CHECK_LUA + """
for field, _ in pairs(redis.call('HGETALL', KEYS[1])) do
  if string.sub(field, 1, 2) == 'm:' then
    redis.call('HDEL', KEYS[1], field)
  end
end
redis.call('HSET', KEYS[1], 'status', 'assembling')
redis.call('ZADD', KEYS[2], tonumber(ARGV[2]), ARGV[3])
redis.call('PEXPIRE', KEYS[1], ARGV[4])
return 1
"""

_ADD_MEMBER_LUA = _OWNER_CHECK_LUA + """
redis.call('HSET', KEYS[1], ARGV[2], ARGV[3])
return 1
"""

_CONFIRM_LUA = _OWNER_CHECK_LUA + """
redis.call('HSET', KEYS[1], 'status', 'committed')
redis.call('ZADD', KEYS[2], tonumber(ARGV[2]), ARGV[3])
redis.call('PEXPIRE', KEYS[1], ARGV[4])
return 1
"""

_RELEASE_LUA = """
if ARGV[1] ~= '' and
    redis.call('HGET', KEYS[1], 'owner') ~= ARGV[1] then
  return 0
end
redis.call('DEL', KEYS[1])
redis.call('ZREM', KEYS[2], ARGV[2])
return 1
"""

_REFRESH_LUA = _OWNER_CHECK_LUA + """
redis.call('ZADD', KEYS[2], tonumber(ARGV[2]), ARGV[3])
redis.call('PEXPIRE', KEYS[1], ARGV[4])
return 1
"""


class RedisBundleStore(BundleStore):
    """Redis reservation store shared by every instance on the plane."""

    distributed: bool = True

    def __init__(
        self,
        *,
        client: aioredis.Redis | None = None,
        url: str | None = None,
        key_prefix: str = "purser",
    ) -> None:
        if client is None and url is None:
            raise ConfigError("RedisBundleStore requires a client or url")

        from redis import asyncio as aioredis

        self._client = client or aioredis.Redis.from_url(
            url,
            protocol=2,
            socket_connect_timeout=5.0,
            socket_timeout=5.0,
        )
        self.kp = key_prefix

    def _meta(self, bundle_id: str) -> str:
        return f"{self.kp}:bundle:v2:{bundle_id}"

    def _dates(self) -> str:
        return f"{self.kp}:bundle:v2:dates"

    def _seq_key(self) -> str:
        return f"{self.kp}:bundle:v2:seq"

    @_fail_closed
    async def next_seq(self) -> int:
        raw = await self._client.incr(self._seq_key())
        return int(raw)

    @_fail_closed
    async def admit(
        self,
        bundle_id: str,
        consumer: str | None,
        pools: tuple[str, ...],
        ttl: float,
        *,
        owner: str | None = None,
    ) -> str:
        owner = owner or uuid.uuid4().hex
        reason = await self._admit(
            bundle_id,
            consumer,
            pools,
            ttl,
            owner=owner,
            max_total=None,
            max_per_consumer=None,
            pool_limits={},
        )
        if reason == "duplicate":
            raise ConfigError(f"bundle id {bundle_id!r} is already in use")
        return owner

    @_fail_closed
    async def try_admit(
        self,
        bundle_id: str,
        consumer: str | None,
        pools: tuple[str, ...],
        ttl: float,
        *,
        max_total: int | None,
        max_per_consumer: int | None,
        pool_limits: dict[str, int],
        owner: str | None = None,
    ) -> str | None:
        return await self._admit(
            bundle_id,
            consumer,
            pools,
            ttl,
            owner=owner or uuid.uuid4().hex,
            max_total=max_total,
            max_per_consumer=max_per_consumer,
            pool_limits=pool_limits,
        )

    async def _admit(
        self,
        bundle_id: str,
        consumer: str | None,
        pools: tuple[str, ...],
        ttl: float,
        *,
        owner: str,
        max_total: int | None,
        max_per_consumer: int | None,
        pool_limits: dict[str, int],
    ) -> str | None:
        raw = await self._client.eval(
            _ADMIT_LUA,
            2,
            self._dates(),
            self._meta(bundle_id),
            _now(),
            max(1, int(ttl * 1000)),
            bundle_id,
            consumer or "",
            json.dumps(list(pools)),
            "" if max_total is None else max_total,
            "" if max_per_consumer is None else max_per_consumer,
            json.dumps(pool_limits),
            f"{self.kp}:bundle:v2:",
            owner,
        )
        if not raw:
            return None
        return raw.decode() if isinstance(raw, bytes) else str(raw)

    def _require_generation(self, result: Any, bundle_id: str) -> None:
        if not result:
            raise ConfigError(f"bundle {bundle_id!r} marker generation changed")

    @_fail_closed
    async def begin_members(
        self, bundle_id: str, ttl: float, *, owner: str | None = None
    ) -> None:
        result = await self._client.eval(
            _BEGIN_MEMBERS_LUA,
            2,
            self._meta(bundle_id),
            self._dates(),
            owner or "",
            _now() + ttl,
            bundle_id,
            max(1, int(ttl * 1000)),
        )
        self._require_generation(result, bundle_id)

    @_fail_closed
    async def add_member(
        self,
        bundle_id: str,
        member: ReservationMember,
        *,
        owner: str | None = None,
    ) -> None:
        result = await self._client.eval(
            _ADD_MEMBER_LUA,
            1,
            self._meta(bundle_id),
            owner or "",
            f"m:{member.pool}",
            json.dumps([member.rid, member.token]),
        )
        self._require_generation(result, bundle_id)

    @_fail_closed
    async def confirm(
        self, bundle_id: str, ttl: float, *, owner: str | None = None
    ) -> None:
        result = await self._client.eval(
            _CONFIRM_LUA,
            2,
            self._meta(bundle_id),
            self._dates(),
            owner or "",
            _now() + ttl,
            bundle_id,
            max(1, int(ttl * 1000)),
        )
        self._require_generation(result, bundle_id)

    @_fail_closed
    async def get(self, bundle_id: str) -> Reservation | None:
        key = self._meta(bundle_id)
        raw = await self._client.hgetall(key)
        if not raw:
            return None
        status = (raw.get(b"status") or b"fair").decode()
        consumer = (raw.get(b"consumer") or b"").decode() or None
        owner = (raw.get(b"owner") or b"").decode()
        pools = tuple(json.loads((raw.get(b"pools") or b"[]").decode()))
        members: dict[str, ReservationMember] = {}
        for field_name, value in raw.items():
            name = field_name.decode()
            if not name.startswith("m:"):
                continue
            pool = name[2:]
            rid, token = json.loads(value.decode())
            members[pool] = ReservationMember(pool=pool, rid=rid, token=token)
        score = await self._client.zscore(self._dates(), bundle_id)
        return Reservation(
            bundle_id=bundle_id,
            consumer=consumer,
            pools=pools,
            status=status,
            members=members,
            expires_at=float(score or 0.0),
            owner=owner,
        )

    async def _scan(self, *, active: bool, now: float) -> list[Reservation]:
        if active:
            ids = await self._client.zrangebyscore(self._dates(), now, "+inf")
        else:
            ids = await self._client.zrangebyscore(self._dates(), "-inf", now)
        out: list[Reservation] = []
        for raw_id in ids:
            bundle_id = raw_id.decode() if isinstance(raw_id, bytes) else raw_id
            res = await self.get(bundle_id)
            if res is None:
                continue
            if active and not res.active(now):
                continue
            out.append(res)
        return out

    async def active(self, now: float) -> list[Reservation]:
        return await self._scan(active=True, now=now)

    async def expired(self, now: float) -> list[Reservation]:
        return await self._scan(active=False, now=now)

    @_fail_closed
    async def release(
        self, bundle_id: str, *, owner: str | None = None
    ) -> None:
        result = await self._client.eval(
            _RELEASE_LUA,
            2,
            self._meta(bundle_id),
            self._dates(),
            owner or "",
            bundle_id,
        )
        if not result and owner is None:
            return
        self._require_generation(result, bundle_id)

    @_fail_closed
    async def refresh(
        self, bundle_id: str, ttl: float, *, owner: str | None = None
    ) -> None:
        result = await self._client.eval(
            _REFRESH_LUA,
            2,
            self._meta(bundle_id),
            self._dates(),
            owner or "",
            _now() + ttl,
            bundle_id,
            max(1, int(ttl * 1000)),
        )
        self._require_generation(result, bundle_id)
