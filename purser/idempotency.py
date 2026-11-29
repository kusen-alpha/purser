"""Write idempotency store: return the first result for repeated keys."""

from __future__ import annotations

import json
import time
import uuid
from dataclasses import dataclass, field
from typing import Any


@dataclass(slots=True)
class IdempotencyStore:
    """Process-local store.  Use :class:`RedisIdempotencyStore` when several
    API instances share the same clients."""

    ttl: float = 600.0
    _items: dict[str, tuple[float, dict[str, Any]]] = field(default_factory=dict)
    _claims: dict[str, tuple[float, str]] = field(default_factory=dict)

    def get(self, key: str) -> dict[str, Any] | None:
        item = self._items.get(key)
        if item is None:
            return None
        expires, result = item
        if expires < time.time():
            self._items.pop(key, None)
            return None
        return result

    def put(self, key: str, result: dict[str, Any]) -> None:
        self._items[key] = (time.time() + self.ttl, result)

    async def aget(self, key: str) -> dict[str, Any] | None:
        return self.get(key)

    async def aput(self, key: str, result: dict[str, Any]) -> None:
        self.put(key, result)

    async def aclaim(self, key: str) -> str | None:
        now = time.time()
        claim = self._claims.get(key)
        if claim is not None and claim[0] > now:
            return None
        owner = uuid.uuid4().hex
        self._claims[key] = (now + self.ttl, owner)
        return owner

    async def arelease_claim(self, key: str, owner: str) -> bool:
        claim = self._claims.get(key)
        if claim is None or claim[1] != owner:
            return False
        self._claims.pop(key, None)
        return True

    async def arefresh_claim(self, key: str, owner: str, ttl: float) -> bool:
        claim = self._claims.get(key)
        if claim is None or claim[1] != owner:
            return False
        self._claims[key] = (time.time() + ttl, owner)
        return True


_RELEASE_CLAIM_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
"""

_REFRESH_CLAIM_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 0
"""


class RedisIdempotencyStore:
    """Shared idempotency keys for multi-instance deployments."""

    def __init__(
        self,
        *,
        url: str | None = None,
        client: Any = None,
        ttl: float = 600.0,
        prefix: str = "purser:idem:",
    ) -> None:
        self.ttl = ttl
        self._url = url
        self._client = client
        self._prefix = prefix

    async def _redis(self) -> Any:
        if self._client is None:
            if not self._url:
                raise RuntimeError("RedisIdempotencyStore needs url or client")
            import redis.asyncio as aioredis

            self._client = aioredis.from_url(self._url, decode_responses=True)
        return self._client

    async def aget(self, key: str) -> dict[str, Any] | None:
        client = await self._redis()
        raw = await client.get(self._prefix + key)
        if raw is None:
            return None
        result: dict[str, Any] = json.loads(raw)
        return result

    async def aput(self, key: str, result: dict[str, Any]) -> None:
        client = await self._redis()
        await client.set(
            self._prefix + key, json.dumps(result), ex=max(1, int(self.ttl))
        )

    async def aclaim(self, key: str) -> str | None:
        client = await self._redis()
        owner = uuid.uuid4().hex
        acquired = await client.set(
            self._prefix + "claim:" + key,
            owner,
            nx=True,
            ex=max(1, int(self.ttl)),
        )
        return owner if acquired else None

    async def arelease_claim(self, key: str, owner: str) -> bool:
        client = await self._redis()
        return bool(
            await client.eval(
                _RELEASE_CLAIM_LUA,
                1,
                self._prefix + "claim:" + key,
                owner,
            )
        )

    async def arefresh_claim(self, key: str, owner: str, ttl: float) -> bool:
        client = await self._redis()
        return bool(
            await client.eval(
                _REFRESH_CLAIM_LUA,
                1,
                self._prefix + "claim:" + key,
                owner,
                max(1, int(ttl * 1000)),
            )
        )

    async def aclose(self) -> None:
        if self._client is not None:
            close = getattr(self._client, "aclose", None) or getattr(
                self._client, "close", None
            )
            if close is not None:
                await close()
            self._client = None
