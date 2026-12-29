"""Async HTTP facade for a running Purser service."""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import random
import uuid
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, cast

from purser.core.events import EventCursorGap
from purser.core.resource import Lease, UsageOutcome
from purser.errors import BackendUnavailable, PurserError, error_by_code
from purser.results import ImportReport

logger = logging.getLogger(__name__)
_MISSING = object()


def _dependency() -> Any:
    try:
        import httpx
    except ImportError as exc:
        raise ImportError("HTTP facades require httpx; install httpx") from exc
    return httpx


def _records(items: Sequence[Any]) -> list[dict[str, Any]]:
    return [item if isinstance(item, dict) else item.to_dict() for item in items]


def _global_cursor(raw: Any) -> dict[str, Any]:
    if raw is None or isinstance(raw, int):
        pools: Any = {}
    else:
        value = json.loads(raw) if isinstance(raw, str) else raw
        if not isinstance(value, dict):
            raise ValueError("global event cursor must be an object")
        if set(value) == {"version", "pools"}:
            if value["version"] != 1 or not isinstance(value["pools"], dict):
                raise ValueError("invalid global event cursor envelope")
            pools = value["pools"]
        else:
            pools = value
    if not isinstance(pools, dict):
        raise ValueError("global event cursor pools must be an object")
    return {"version": 1, "pools": pools}


def _lease(data: Mapping[str, Any], pool: str) -> HttpLease:
    return HttpLease.from_dict(data, pool)


def _import_report(data: Mapping[str, Any]) -> ImportReport:
    return ImportReport(
        imported=int(data.get("imported", 0)),
        updated=int(data.get("updated", 0)),
        skipped=int(data.get("skipped", 0)),
        errors=list(data.get("errors") or []),
        batch_id=data.get("batch_id"),
        validation=list(data.get("validation") or []),
    )


@dataclass(slots=True)
class HttpLease(Lease):
    pool_name: str = ""
    _owner_pool: Any = None
    _tracked: bool = True

    @property
    def tracked(self) -> bool:
        return self._tracked

    @classmethod
    def from_dict(cls, data: Mapping[str, Any], pool: str) -> HttpLease:
        lease = cls(
            token=str(data["token"]),
            pool=pool,
            rid=str(data["rid"]),
            consumer=data.get("consumer"),
            slots=int(data.get("slots", 1)),
            started_at=float(data.get("started_at", 0)),
            expires_at=float(data.get("expires_at", 0)),
            priority=int(data.get("priority", 0)),
            use_limit=data.get("use_limit"),
            used=int(data.get("used", 0)),
            trace_id=data.get("trace_id"),
            target=data.get("target"),
            outcome=UsageOutcome(data.get("outcome", "ok")),
            payload=data.get("payload"),
            pool_name=pool,
            _tracked=bool(data.get("tracked", True)),
        )
        return lease

    def _pool(self) -> HttpPool:
        if self._owner_pool is None:
            raise RuntimeError("HTTP lease is not attached to a pool")
        return cast(HttpPool, self._owner_pool)

    async def renew(
        self, *, used: int | None = None, idempotency_key: str | None = None
    ) -> float:
        result = await self._pool().renew(
            self, used=used, idempotency_key=idempotency_key
        )
        self.expires_at = float(result["expires_at"])
        self.used = int(result["used"])
        return self.expires_at

    async def release(
        self,
        *,
        outcome: UsageOutcome | str | None = None,
        used: int | None = None,
        latency_ms: float | None = None,
        idempotency_key: str | None = None,
    ) -> bool:
        result = await self._pool().release(
            self,
            outcome=outcome,
            used=used,
            latency_ms=latency_ms,
            idempotency_key=idempotency_key,
        )
        self.outcome = UsageOutcome(result.get("outcome", "ok"))
        return True

    async def ban(self, *, reason: str) -> bool:
        raise NotImplementedError(
            "HTTP leases do not support ban; call pool.admin.ban(rid, reason=...)"
        )

    async def __aenter__(self) -> HttpLease:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.release(outcome=self.outcome)


@dataclass(slots=True)
class HttpBundleLease:
    bundle_id: str
    consumer: str | None
    members: dict[str, HttpLease]

    def member(self, pool: str) -> HttpLease:
        return self.members[pool]

    def ids(self) -> dict[str, str]:
        return {pool: lease.rid for pool, lease in self.members.items()}

    async def release(self, **kwargs: Any) -> None:
        if self._owner is None:
            raise RuntimeError("HTTP bundle is not attached to a client")
        await self._owner.release_bundle(self, **kwargs)

    _owner: HttpPurser

    async def __aenter__(self) -> HttpBundleLease:
        return self

    async def __aexit__(self, *_exc: Any) -> None:
        await self.release()


class HttpPool:
    def __init__(self, owner: HttpPurser, name: str) -> None:
        self._owner = owner
        self.name = name
        self.admin = _HttpAdmin(self)

    def attach(self, lease: HttpLease) -> HttpLease:
        lease._owner_pool = self
        return lease

    async def stats(self) -> dict[str, Any]:
        return await self._owner._request_dict("GET", f"/pools/{self.name}")

    async def reconfigure(self, **kwargs: Any) -> dict[str, Any]:
        config = kwargs.pop("config", None)
        merged = config.to_dict() if hasattr(config, "to_dict") else dict(config or {})
        merged.update(kwargs)
        return await self._owner._request_dict(
            "PATCH", f"/pools/{self.name}", json={"config": merged}
        )

    async def get(self, rid: str, *, include_secrets: bool = False) -> dict[str, Any] | None:
        try:
            return await self._owner._request_dict(
                "GET",
                f"/pools/{self.name}/resources/{rid}",
                params={"include_secrets": str(include_secrets).lower()},
            )
        except PurserError as exc:
            if exc.code in {"not_found", "resource_not_found"}:
                return None
            raise

    async def require(self, rid: str, *, include_secrets: bool = False) -> dict[str, Any]:
        result = await self.get(rid, include_secrets=include_secrets)
        if result is None:
            from purser.errors import ResourceNotFound

            raise ResourceNotFound(rid)
        return result

    async def _resource_page(self, **kwargs: Any) -> dict[str, Any]:
        params: dict[str, Any] = {}
        for key, value in kwargs.items():
            if value is None:
                continue
            if key == "states":
                key = "state"
                value = ",".join(getattr(v, "value", v) for v in value)
            elif key == "tags":
                key = "tag"
                value = ",".join(sorted(value))
            params[key] = value
        return await self._owner._request_dict(
            "GET", f"/pools/{self.name}/resources", params=params
        )

    async def query(self, **kwargs: Any) -> list[dict[str, Any]]:
        result = await self._resource_page(**kwargs)
        return cast(list[dict[str, Any]], result["resources"])

    async def list_resources(self, **kwargs: Any) -> list[dict[str, Any]]:
        return await self.query(**kwargs)

    async def counts(self, *, by_name: bool = False) -> dict[str, Any]:
        return cast(dict[str, Any], (await self.stats())["counts"])

    async def count_matching(self, **kwargs: Any) -> int:
        result = await self._resource_page(**kwargs)
        return int(result["total"])

    async def iter_resources(self, **kwargs: Any) -> AsyncIterator[dict[str, Any]]:
        offset = 0
        while True:
            page = await self.query(limit=1000, offset=offset, **kwargs)
            for item in page:
                yield item
            if len(page) < 1000:
                return
            offset += len(page)

    async def describe(self, resource: Any, *, secret: bool = False) -> dict[str, Any]:
        rid = resource if isinstance(resource, str) else resource["id"]
        result = await self.get(rid, include_secrets=secret)
        if result is None:
            from purser.errors import ResourceNotFound

            raise ResourceNotFound(rid)
        return result

    async def acquire(
        self, req: Any = None, *, idempotency_key: str | None = None, **kwargs: Any
    ) -> HttpLease:
        body = dict(kwargs)
        if req is not None:
            from dataclasses import asdict

            body.update(asdict(req))
            body["tags"] = sorted(req.tags)
        result = await self._owner._request_dict(
            "POST",
            f"/pools/{self.name}/leases",
            json=body,
            idempotency_key=idempotency_key,
        )
        return self.attach(_lease(result["leases"][0], self.name))

    def lease(self, req: Any = None, **kwargs: Any) -> Any:
        from contextlib import asynccontextmanager

        @asynccontextmanager
        async def context() -> AsyncIterator[HttpLease]:
            lease = await self.acquire(req, **kwargs)
            async with lease:
                yield lease

        return context()

    async def acquire_many(
        self, count: int, req: Any = None, *, idempotency_key: str | None = None, **kwargs: Any
    ) -> Any:
        from purser.facade import BatchLease

        body = dict(kwargs)
        body["count"] = count
        if req is not None:
            from dataclasses import asdict

            body.update(asdict(req))
            body["tags"] = sorted(req.tags)
        result = await self._owner._request_dict(
            "POST",
            f"/pools/{self.name}/leases",
            json=body,
            idempotency_key=idempotency_key,
        )
        return BatchLease([self.attach(_lease(item, self.name)) for item in result["leases"]])

    async def renew(
        self,
        lease: HttpLease,
        *,
        used: int | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        return await self._owner._request_dict(
            "POST",
            f"/pools/{self.name}/leases/{lease.token}/renew",
            json={"used": used},
            idempotency_key=idempotency_key,
        )

    async def release(
        self,
        lease: HttpLease,
        *,
        outcome: UsageOutcome | str | None = None,
        used: int | None = None,
        latency_ms: float | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        return await self._owner._request_dict(
            "DELETE",
            f"/pools/{self.name}/leases/{lease.token}",
            json={
                "outcome": getattr(outcome, "value", outcome),
                "used": used,
                "latency_ms": latency_ms,
            },
            idempotency_key=idempotency_key,
        )

    async def lease_by_token(self, token: str) -> HttpLease | None:
        try:
            result = await self._owner._request_dict(
                "GET", f"/pools/{self.name}/leases/{token}"
            )
        except PurserError as exc:
            if exc.code in {"not_found", "resource_not_found"}:
                return None
            raise
        return self.attach(_lease(result["lease"], self.name))

    async def leases(self, rid: str | None = None) -> list[HttpLease]:
        result = await self._owner._request_dict(
            "GET", f"/pools/{self.name}/leases", params={"rid": rid}
        )
        return [self.attach(_lease(item, self.name)) for item in result["leases"]]

    async def release_consumer(
        self,
        consumer: str,
        *,
        outcome: UsageOutcome | str | None = None,
        idempotency_key: str | None = None,
        **kwargs: Any,
    ) -> dict[str, Any]:
        return await self._owner._request_dict(
            "DELETE",
            f"/pools/{self.name}/leases",
            params={
                "consumer": consumer,
                "outcome": getattr(outcome, "value", outcome),
                **kwargs,
            },
            idempotency_key=idempotency_key,
        )

    async def upsert(
        self,
        records: Sequence[Any],
        *,
        idempotency_key: str | None = None,
        **kwargs: Any,
    ) -> ImportReport:
        kwargs.pop("operator", None)
        result = await self._owner._request_dict(
            "POST",
            f"/pools/{self.name}/resources",
            json={"records": _records(records), **kwargs},
            idempotency_key=idempotency_key,
        )
        return _import_report(result)

    async def generate(
        self,
        specs: Sequence[Any],
        *,
        idempotency_key: str | None = None,
        **kwargs: Any,
    ) -> ImportReport:
        kwargs.pop("operator", None)
        result = await self._owner._request_dict(
            "POST",
            f"/pools/{self.name}/generate",
            json={"records": _records(specs), **kwargs},
            idempotency_key=idempotency_key,
        )
        return _import_report(result)

    async def batches(self) -> list[dict[str, Any]]:
        result = await self._owner._request_dict("GET", f"/pools/{self.name}/batches")
        return cast(list[dict[str, Any]], result["batches"])

    async def validate_jobs(self) -> list[dict[str, Any]]:
        result = await self._owner._request_dict(
            "GET", f"/pools/{self.name}/validate-jobs"
        )
        return cast(list[dict[str, Any]], result["jobs"])

    async def validate_job(self, job_id: str) -> dict[str, Any] | None:
        try:
            return await self._owner._request_dict(
                "GET", f"/pools/{self.name}/validate-jobs/{job_id}"
            )
        except PurserError as exc:
            if exc.code == "not_found":
                return None
            raise

    async def cancel_validate_job(self, job_id: str) -> dict[str, Any]:
        return await self._owner._request_dict(
            "POST", f"/pools/{self.name}/validate-jobs/{job_id}/cancel"
        )

    async def events(
        self, callback: Callable[[dict[str, Any]], Any] | None = None, *, after_seq: int = 0
    ) -> AsyncIterator[dict[str, Any]]:
        async for event in self._owner.events(self, callback=callback, after_seq=after_seq):
            yield event


class _HttpAdmin:
    _actions = {
        "validate": "validate",
        "set_state": "admin-state",
        "cancel_drain": "cancel-drain",
        "restore": "restore",
        "start_ban": "ban",
    }

    def __init__(self, pool: HttpPool) -> None:
        self._pool = pool

    def __getattr__(self, name: str) -> Any:
        async def call(rid: str, **kwargs: Any) -> dict[str, Any]:
            action = self._actions.get(name, name.replace("_", "-"))
            return await self._pool._owner._request_dict(
                "POST",
                f"/pools/{self._pool.name}/resources/{rid}/{action}",
                json=kwargs,
            )

        return call

    async def validate_check(
        self, rid: str, check: str, **kwargs: Any
    ) -> dict[str, Any]:
        return await self._pool._owner._request_dict(
            "POST",
            f"/pools/{self._pool.name}/resources/{rid}/validate",
            json={"check": check, **kwargs},
        )

    async def recall(self, batch_id: str, **kwargs: Any) -> dict[str, Any]:
        return await self._pool._owner._request_dict(
            "POST",
            f"/pools/{self._pool.name}/recall",
            json={"batch_id": batch_id, **kwargs},
        )

    async def maintain(self, task: str) -> dict[str, Any]:
        return await self._pool._owner._request_dict(
            "POST", f"/pools/{self._pool.name}/maintenance/{task}"
        )

    async def switch(
        self, rid: str, *, idempotency_key: str | None = None, **kwargs: Any
    ) -> dict[str, Any]:
        return await self._pool._owner._request_dict(
            "POST",
            f"/pools/{self._pool.name}/resources/{rid}/switch",
            json=kwargs,
            idempotency_key=idempotency_key,
        )

    async def update(self, rid: str, **kwargs: Any) -> dict[str, Any]:
        return await self._pool._owner._request_dict(
            "PUT", f"/pools/{self._pool.name}/resources/{rid}", json=kwargs
        )

    async def apply_defaults(
        self, *, idempotency_key: str | None = None, **kwargs: Any
    ) -> dict[str, Any]:
        return await self._pool._owner._request_dict(
            "POST",
            f"/pools/{self._pool.name}/apply-defaults",
            json=kwargs,
            idempotency_key=idempotency_key,
        )

    async def force_revoke(self, rid: str, **kwargs: Any) -> dict[str, Any]:
        return await self._pool._owner._request_dict(
            "POST", f"/pools/{self._pool.name}/resources/{rid}/revoke", json=kwargs
        )

    async def move(self, rid: str, target: Any, **kwargs: Any) -> dict[str, Any]:
        name = target if isinstance(target, str) else target.name
        return await self._pool._owner._request_dict(
            "POST",
            f"/pools/{self._pool.name}/resources/{rid}/move",
            json={"target_pool": name, **kwargs},
        )


class HttpPurser:
    def __init__(
        self,
        base_url: str,
        *,
        api_key: str | None = None,
        timeout: float = 30.0,
        retry_reads: bool = True,
        retry_writes: bool = False,
        max_retries: int = 3,
        transport: Any = None,
    ) -> None:
        httpx = _dependency()
        self._httpx = httpx
        headers = {"Authorization": f"Bearer {api_key}"} if api_key else {}
        self._client = httpx.AsyncClient(
            base_url=base_url.rstrip("/") + "/",
            headers=headers,
            timeout=timeout,
            transport=transport,
        )
        self._retry_reads = retry_reads
        self._retry_writes = retry_writes
        self._max_retries = max(0, max_retries)
        self._tasks: set[asyncio.Task[Any]] = set()
        self._closed = False

    @property
    def started(self) -> bool:
        return not self._closed

    async def start(self) -> None:
        if self._closed:
            raise RuntimeError("HTTP client is closed; create a new instance")

    async def close(self) -> None:
        self._closed = True
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await self._client.aclose()

    async def __aenter__(self) -> HttpPurser:
        await self.start()
        return self

    async def __aexit__(self, *_exc: Any) -> None:
        await self.close()

    async def _request_dict(
        self,
        method: str,
        path: str,
        *,
        json: Any = None,
        params: Mapping[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        return cast(
            dict[str, Any],
            await self._request(
                method,
                path,
                json=json,
                params=params,
                idempotency_key=idempotency_key,
            ),
        )

    async def _request(
        self,
        method: str,
        path: str,
        *,
        json: Any = None,
        params: Mapping[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> Any:
        safe = method.upper() in {"GET", "HEAD", "OPTIONS"}
        retry = self._retry_reads if safe else self._retry_writes
        key = idempotency_key or (None if safe else str(uuid.uuid4()))
        headers = {"Idempotency-Key": key} if key else {}
        clean_params = {k: v for k, v in (params or {}).items() if v is not None}
        for attempt in range(self._max_retries + 1):
            try:
                response = await self._client.request(
                    method, path.lstrip("/"), json=json, params=clean_params, headers=headers
                )
            except self._httpx.RequestError as exc:
                if attempt >= self._max_retries or not retry:
                    raise BackendUnavailable(f"Purser request failed: {exc}") from exc
                await asyncio.sleep(min(2.0, 0.05 * 2**attempt) + random.random() * 0.02)
                continue
            if response.status_code < 400:
                return response.json() if response.content else None
            try:
                payload = response.json()
            except ValueError:
                payload = {"detail": response.text}
            detail = payload.get("detail", response.text)
            code = payload.get("code", "http_error")
            cls = error_by_code(code)
            if cls is not None:
                error = cls(detail if isinstance(detail, str) else json.dumps(detail))
            elif response.status_code >= 500:
                error = BackendUnavailable(str(detail))
            else:
                error = PurserError(str(detail))
                error.code = code
            error.retryable = bool(payload.get("retryable", response.status_code >= 500))
            if response.status_code == 410 and isinstance(detail, dict):
                raise EventCursorGap(
                    int(detail.get("after_seq", 0)),
                    int(detail.get("oldest_seq", 0)),
                    int(detail.get("latest_seq", 0)),
                )
            if retry and (response.status_code == 429 or response.status_code >= 500):
                if attempt < self._max_retries:
                    await asyncio.sleep(min(2.0, 0.05 * 2**attempt))
                    continue
            raise error
        raise AssertionError("unreachable")

    async def create_pool(
        self, name: str, kind: str, *, idempotency_key: str | None = None, **kwargs: Any
    ) -> HttpPool:
        await self._pool_payload(
            name, kind, kwargs, path="/pools", idempotency_key=idempotency_key
        )
        return HttpPool(self, name)

    async def ensure_pool(
        self, name: str, kind: str, *, idempotency_key: str | None = None, **kwargs: Any
    ) -> HttpPool:
        await self._pool_payload(
            name, kind, kwargs, path="/pools/ensure", idempotency_key=idempotency_key
        )
        return HttpPool(self, name)

    async def _pool_payload(
        self,
        name: str,
        kind: str,
        kwargs: dict[str, Any],
        *,
        path: str,
        idempotency_key: str | None = None,
    ) -> None:
        config = kwargs.pop("config", None)
        merged = config.to_dict() if hasattr(config, "to_dict") else dict(config or {})
        merged.update(kwargs)
        await self._request(
            "POST",
            path,
            json={"name": name, "kind": kind, "config": merged},
            idempotency_key=idempotency_key,
        )

    async def get_pool(self, name: str, *, default: Any = _MISSING) -> HttpPool | Any:
        try:
            await self._request_dict("GET", f"/pools/{name}")
        except PurserError as exc:
            if exc.code in {"not_found", "pool_not_found"}:
                if default is _MISSING:
                    raise
                return default
            raise
        return HttpPool(self, name)

    async def pool_names(self) -> list[str]:
        result = await self._request_dict("GET", "/pools")
        return [pool["name"] for pool in result["pools"]]

    async def delete_pool(self, name: str, **kwargs: Any) -> dict[str, Any]:
        return await self._request_dict("DELETE", f"/pools/{name}", params={"force": kwargs.get("force", False)})

    async def acquire_bundle(self, request: Any, **overrides: Any) -> HttpBundleLease:
        from dataclasses import asdict

        if hasattr(request, "slots"):
            body = asdict(request)
            body["slots"] = [
                {
                    "pool": slot.pool,
                    "rid": slot.rid,
                    "req": asdict(slot.req) if slot.req else None,
                    "match": asdict(slot.match) if slot.match else None,
                }
                for slot in request.slots
            ]
            for slot in body["slots"]:
                if slot["req"] is not None:
                    slot["req"]["tags"] = sorted(slot["req"]["tags"])
        else:
            body = dict(request)
        body.update(overrides)
        pool = body["slots"][0]["pool"]
        result = await self._request_dict("POST", f"/pools/{pool}/leases", json={"bundle": body})
        members = {
            name: HttpPool(self, name).attach(_lease(data, name))
            for name, data in result["members"].items()
        }
        bundle = HttpBundleLease(
            result["bundle_id"], result.get("consumer"), members, self
        )
        return bundle

    async def release_bundle(self, bundle: HttpBundleLease, **kwargs: Any) -> None:
        outcomes = {
            name: getattr(value, "value", value)
            for name, value in (kwargs.get("outcome_by_pool") or {}).items()
        }
        used = kwargs.get("used_by_pool") or {}
        pool = next(iter(bundle.members))
        await self._request_dict(
            "POST",
            f"/pools/{pool}/bundles/{bundle.bundle_id}/release",
            json={"outcomes": outcomes, "used": used},
        )

    async def gc_bundles(self, pool: str) -> dict[str, Any]:
        return await self._request_dict("POST", f"/pools/{pool}/bundles/gc")

    async def report_usage(self, **kwargs: Any) -> dict[str, Any]:
        return await self._request_dict("GET", "/reports/usage", params=kwargs)

    async def backup(self, **kwargs: Any) -> dict[str, Any]:
        return await self._request_dict("GET", "/backup")

    async def restore(self, document: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
        return await self._request_dict(
            "POST", "/restore", json=document, params={"conflict": kwargs.get("conflict", "skip")}
        )

    async def adapters(self) -> list[dict[str, Any]]:
        result = await self._request_dict("GET", "/adapters")
        return cast(list[dict[str, Any]], result["adapters"])

    async def audit(self, **kwargs: Any) -> dict[str, Any]:
        return await self._request_dict("GET", "/audit", params=kwargs)

    async def config_schema(self) -> dict[str, Any]:
        return await self._request_dict("GET", "/config/schema")

    async def metrics_snapshot(self) -> dict[str, Any]:
        return await self._request_dict("GET", "/metrics/snapshot")

    async def service_status(self) -> dict[str, Any]:
        return await self._request_dict("GET", "/service")

    async def operation(self, intent_id: str) -> dict[str, Any]:
        return await self._request_dict("GET", f"/operations/{intent_id}")

    async def drain(self, pool: str, **kwargs: Any) -> dict[str, Any]:
        return await self._request_dict("POST", f"/pools/{pool}/drain", json=kwargs)

    async def recall(self, pool: str, batch_id: str, **kwargs: Any) -> dict[str, Any]:
        return await self._request_dict(
            "POST", f"/pools/{pool}/recall", json={"batch_id": batch_id, **kwargs}
        )

    async def maintenance(self, pool: str, task: str) -> dict[str, Any]:
        return await self._request_dict("POST", f"/pools/{pool}/maintenance/{task}")

    async def event_history(self, *, pool: str | None = None, **kwargs: Any) -> dict[str, Any]:
        path = f"/pools/{pool}/events/history" if pool else "/events/history"
        return await self._request_dict("GET", path, params=kwargs)

    async def events(
        self,
        pool: str | HttpPool | None = None,
        callback: Callable[[dict[str, Any]], Any] | None = None,
        *,
        after_seq: int | str = 0,
    ) -> AsyncIterator[dict[str, Any]]:
        name = pool if isinstance(pool, str) else pool.name if pool else None
        path = f"/pools/{name}/events" if name else "/events"
        cursor: Any = after_seq
        if name is None:
            cursor = _global_cursor(after_seq)
        backoff = 0.5
        while not self._closed:
            wire_cursor = cursor if name else json.dumps(cursor, separators=(",", ":"))
            params = {"after_seq": cursor} if name else {"cursor": wire_cursor}
            headers = {"Last-Event-ID": str(wire_cursor)}
            try:
                async with self._client.stream(
                    "GET", path, params=params, headers=headers
                ) as response:
                    if response.status_code >= 400:
                        await response.aread()
                        payload = response.json()
                        if response.status_code == 410:
                            detail = payload["detail"]
                            raise EventCursorGap(
                                int(detail.get("after_seq", 0)),
                                int(detail.get("oldest_seq", 0)),
                                int(detail.get("latest_seq", 0)),
                            )
                        raise PurserError(str(payload.get("detail", response.text)))
                    event_id: str | None = None
                    data_lines: list[str] = []
                    async for line in response.aiter_lines():
                        if line.startswith("id:"):
                            event_id = line[3:].strip()
                        elif line.startswith("data:"):
                            data_lines.append(line[5:].lstrip())
                        elif not line and data_lines:
                            event = json.loads("\n".join(data_lines))
                            data_lines = []
                            if name is None and event_id is not None:
                                cursor = _global_cursor(event_id)
                            else:
                                cursor = event_id if event_id is not None else cursor
                            backoff = 0.5
                            if callback is not None:
                                try:
                                    result = callback(event)
                                    if inspect.isawaitable(result):
                                        await result
                                except Exception:
                                    logger.exception("HTTP event callback failed")
                            else:
                                yield event
            except asyncio.CancelledError:
                raise
            except EventCursorGap:
                raise
            except Exception:
                if self._closed:
                    return
                logger.exception("HTTP event stream interrupted; reconnecting")
            await asyncio.sleep(backoff)
            backoff = min(30.0, backoff * 2)

    async def subscribe(
        self,
        callback: Callable[[dict[str, Any]], Any],
        *,
        pool: str | HttpPool | None = None,
        after_seq: int | str = 0,
    ) -> None:
        async for _event in self.events(pool, callback, after_seq=after_seq):
            pass

    def on_events(
        self,
        callback: Callable[[dict[str, Any]], Any],
        *,
        pool: str | HttpPool | None = None,
        after_seq: int | str = 0,
    ) -> asyncio.Task[None]:
        task = asyncio.create_task(self.subscribe(callback, pool=pool, after_seq=after_seq))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task
