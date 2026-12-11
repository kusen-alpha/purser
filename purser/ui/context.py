"""Per-app service context: authentication, pool lookup and idempotency."""

from __future__ import annotations

import hmac
import inspect
import ipaddress
from collections.abc import Awaitable, Callable
from typing import Any

from fastapi import HTTPException, Request

from purser import Purser, ResourcePool
from purser.ui._helpers import ApiError


def _bearer(request: Request) -> str | None:
    header = request.headers.get("authorization")
    if header and header.lower().startswith("bearer "):
        return str(header[7:]).strip()
    return None


class UiContext:
    """Closures over one ``Purser`` instance and its API keys."""

    def __init__(
        self,
        ps: Purser,
        *,
        api_key: str | None = None,
        readonly_key: str | None = None,
    ) -> None:
        self.ps = ps
        self.api_key = api_key or None
        self.readonly_key = readonly_key or None

    @staticmethod
    def _is_loopback(request: Request) -> bool:
        client = request.scope.get("client")
        if not client:
            return False
        try:
            return ipaddress.ip_address(client[0]).is_loopback
        except ValueError:
            return False

    @staticmethod
    def _matches(token: str, expected: str) -> bool:
        return hmac.compare_digest(token.encode("utf-8"), expected.encode("utf-8"))

    def role(self, request: Request) -> str | None:
        """Return ``admin`` / ``readonly`` or None when unauthorized."""

        header = request.headers.get("authorization")
        if not header:
            if self.api_key is None and self.readonly_key is None:
                return "admin" if self._is_loopback(request) else None
            return None
        token = _bearer(request)
        if not token:
            return None
        if self.api_key and self._matches(token, self.api_key):
            return "admin"
        if self.readonly_key and self._matches(token, self.readonly_key):
            return "readonly"
        return None

    def require(self, request: Request, *, write: bool) -> tuple[str, str | None]:
        role = self.role(request)
        if role is None:
            raise HTTPException(status_code=401, detail="invalid or missing API key")
        if write and role == "readonly":
            raise HTTPException(status_code=403, detail="readonly role cannot write")
        operator = request.headers.get("x-operator") or "api"
        trace_id = request.headers.get("x-trace-id")
        return operator, trace_id

    async def pool_of(self, name: str) -> ResourcePool:
        pool = await self.ps.get_pool(name, default=None)
        if pool is None:
            raise ApiError(
                404, f"pool {name!r} not found", code="pool_not_found"
            )
        return pool

    async def idempotent(
        self, key: str | None, fn: Callable[[], dict[str, Any] | Awaitable[dict[str, Any]]]
    ) -> dict[str, Any]:
        if not key:
            result = fn()
            return await result if inspect.isawaitable(result) else result
        cached = await self.ps.idempotency.aget(key)
        if cached is not None:
            return cached
        result = fn()
        if inspect.isawaitable(result):
            result = await result
        await self.ps.idempotency.aput(key, result)
        return result
