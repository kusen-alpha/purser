"""Semantic readiness checks for one Purser process."""

from __future__ import annotations

import asyncio
import copy
import time
from typing import Any

from purser.control.contracts import (
    CONTROL_PROTOCOL_VERSION,
    SCHEMA_VERSION,
    ReadinessCheck,
    ReadinessReport,
    ReadinessStatus,
)

_DB_TIMEOUT = 0.5
_REDIS_TIMEOUT = 0.3
_TOTAL_TIMEOUT = 1.0
_CACHE_TTL = 1.0


class ReadinessChecker:
    def __init__(self, purser: Any) -> None:
        self.purser = purser
        self._cached: ReadinessReport | None = None
        self._cached_at = 0.0
        self._lock = asyncio.Lock()

    async def check(self, *, force: bool = False) -> ReadinessReport:
        async with self._lock:
            now = time.monotonic()
            if not force and self._cached is not None and now - self._cached_at < _CACHE_TTL:
                return copy.deepcopy(self._cached)
            checks: list[ReadinessCheck] = []
            try:
                await asyncio.wait_for(
                    self._run(checks), timeout=_TOTAL_TIMEOUT
                )
            except asyncio.TimeoutError:
                checks.append(
                    {
                        "name": "budget",
                        "status": "error",
                        "detail": {"timeout_seconds": _TOTAL_TIMEOUT},
                    }
                )
            report: ReadinessReport = {
                "status": (
                    "not_ready"
                    if any(item["status"] == "error" for item in checks)
                    else "ready"
                ),
                "checks": checks,
                "pools": list(await self.purser.pool_names()),
                "checked_at": time.time(),
                "watermark": time.time(),
            }
            self._cached = report
            self._cached_at = time.monotonic()
            return copy.deepcopy(report)

    def _add(
        self,
        checks: list[ReadinessCheck],
        name: str,
        status: ReadinessStatus,
        **detail: Any,
    ) -> None:
        checks.append({"name": name, "status": status, "detail": detail})

    async def _run(self, checks: list[ReadinessCheck]) -> None:
        self._add(checks, "process", "ok", pid_ready=True)
        names = await self.purser.pool_names()
        pools = [await self.purser.get_pool(name) for name in names]
        storages: dict[int, Any] = {}
        coordinations: dict[int, Any] = {}
        for pool in pools:
            storages[id(pool.storage)] = pool.storage
            coordinations[id(pool._coordination)] = pool._coordination
        if not storages:
            self._add(checks, "storage", "skipped", reason="no pools")
        for storage in storages.values():
            await self._check_storage(checks, storage)
        if not coordinations:
            self._add(checks, "coordination", "skipped", reason="no pools")
        for coordination in coordinations.values():
            await self._check_coordination(checks, coordination)
        for pool in pools:
            await self._check_pool(checks, pool)

    async def _check_storage(
        self, checks: list[ReadinessCheck], storage: Any
    ) -> None:
        name = f"storage.{type(storage).__name__}"
        if storage.control_plane_version == 0:
            self._add(checks, name, "ok", mode="legacy-single-instance")
            return
        try:
            probe = await asyncio.wait_for(storage.control_probe(), _DB_TIMEOUT)
        except Exception as exc:
            self._add(checks, name, "error", error=str(exc))
            return
        if probe.get("schema_version") != SCHEMA_VERSION:
            self._add(
                checks,
                name,
                "error",
                schema_version=probe.get("schema_version"),
                expected=SCHEMA_VERSION,
            )
            return
        skew = float(probe.get("clock_skew", 0.0))
        pending = int(probe.get("pending_intents", 0))
        status: ReadinessStatus = (
            "error" if skew > 5.0 else "warning" if skew > 1.0 else "ok"
        )
        self._add(
            checks,
            name,
            status,
            schema_version=probe.get("schema_version"),
            clock_skew_seconds=round(skew, 3),
            pending_intents=pending,
        )
        if pending > 1000:
            self._add(checks, f"{name}.backlog", "warning", pending=pending)

    async def _check_coordination(
        self, checks: list[ReadinessCheck], coordination: Any
    ) -> None:
        name = f"coordination.{type(coordination).__name__}"
        try:
            ok = await asyncio.wait_for(coordination.ping(), _REDIS_TIMEOUT)
        except Exception as exc:
            self._add(checks, name, "error", error=str(exc))
            return
        self._add(checks, name, "ok" if ok else "error", reachable=bool(ok))

    async def _check_pool(self, checks: list[ReadinessCheck], pool: Any) -> None:
        name = f"pool.{pool.name}"
        if not pool.started or not pool._control_ready:
            self._add(
                checks,
                name,
                "error",
                started=pool.started,
                reconciled=pool._control_ready,
            )
        else:
            self._add(checks, name, "ok", reconciled=True)
        storage = pool.storage
        if storage.control_plane_version == 0:
            return
        try:
            state = await asyncio.wait_for(
                storage.control_pool_state(pool.name), _DB_TIMEOUT
            )
        except Exception as exc:
            self._add(checks, f"{name}.binding", "error", error=str(exc))
            return
        protocol = int(state.get("protocol_version") or 0)
        legacy_ephemeral = (
            protocol < 1 and getattr(storage, "_path", None) == ":memory:"
        )
        if protocol < 1 and not legacy_ephemeral:
            self._add(checks, f"{name}.binding", "error", reason="missing binding")
            return
        if legacy_ephemeral:
            self._add(
                checks,
                f"{name}.binding",
                "skipped",
                reason="ephemeral sqlite has no cross-process binding",
            )
        elif protocol > CONTROL_PROTOCOL_VERSION:
            self._add(
                checks,
                f"{name}.binding",
                "error",
                protocol_version=protocol,
                supported=CONTROL_PROTOCOL_VERSION,
            )
            return
        if protocol == CONTROL_PROTOCOL_VERSION:
            config_version = int(state.get("config_version") or 0)
            if config_version != pool._config_version:
                self._add(
                    checks,
                    f"{name}.config",
                    "error",
                    local=pool._config_version,
                    head=config_version,
                )
            else:
                self._add(checks, f"{name}.config", "ok", version=config_version)
            if state.get("adapter_manifest_id") != pool._adapter_manifest_id:
                self._add(
                    checks,
                    f"{name}.adapter",
                    "error",
                    local=pool._adapter_manifest_id,
                    head=state.get("adapter_manifest_id"),
                )
            else:
                self._add(
                    checks,
                    f"{name}.adapter",
                    "ok",
                    manifest_id=pool._adapter_manifest_id,
                )
        else:
            self._add(
                checks,
                f"{name}.protocol",
                "warning",
                protocol_version=protocol,
                target=CONTROL_PROTOCOL_VERSION,
            )
        async def record_ready() -> None:
            store = getattr(pool, "_config_store", None)
            if store is not None and await store.head(pool.name) is not None:
                await store.record_applied(
                    pool.name,
                    self.purser.instance_id,
                    config_version=pool._config_version,
                    manifest_id=pool._adapter_manifest_id,
                    status="ready" if pool._control_ready else "starting",
                )
            else:
                await storage.record_control_instance(
                    pool.name,
                    self.purser.instance_id,
                    config_version=pool._config_version,
                    adapter_manifest_id=pool._adapter_manifest_id,
                    status="ready" if pool._control_ready else "starting",
                )

        try:
            await asyncio.wait_for(record_ready(), _DB_TIMEOUT)
        except Exception as exc:
            self._add(checks, f"{name}.heartbeat", "error", error=str(exc))
        else:
            self._add(checks, f"{name}.heartbeat", "ok")
