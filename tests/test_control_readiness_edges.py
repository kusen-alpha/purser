from __future__ import annotations

import asyncio

import purser.control.readiness as readiness_module
from purser.control.readiness import ReadinessChecker


class FakeCoordination:
    def __init__(self, *, ok: bool = True, error: Exception | None = None) -> None:
        self.ok = ok
        self.error = error

    async def ping(self) -> bool:
        if self.error is not None:
            raise self.error
        return self.ok


class FakeStorage:
    control_plane_version = 2

    def __init__(
        self,
        *,
        probe: dict | None = None,
        probe_error: Exception | None = None,
        state: dict | None = None,
        state_error: Exception | None = None,
        heartbeat_error: Exception | None = None,
        path: str = "file.db",
    ) -> None:
        self.probe = probe or {
            "schema_version": readiness_module.SCHEMA_VERSION,
            "clock_skew": 0.0,
            "pending_intents": 0,
        }
        self.probe_error = probe_error
        self.state = state or {"protocol_version": 2, "config_version": 0}
        self.state_error = state_error
        self.heartbeat_error = heartbeat_error
        self._path = path
        self.recorded: list[tuple] = []

    async def control_probe(self) -> dict:
        if self.probe_error is not None:
            raise self.probe_error
        return self.probe

    async def control_pool_state(self, pool: str) -> dict:
        if self.state_error is not None:
            raise self.state_error
        return self.state

    async def record_control_instance(self, pool: str, instance_id: str, **kwargs) -> None:
        if self.heartbeat_error is not None:
            raise self.heartbeat_error
        self.recorded.append((pool, instance_id, kwargs))


class FakeConfigStore:
    def __init__(self, *, head: dict | None = None, error: Exception | None = None) -> None:
        self._head = head
        self.error = error
        self.applied: list[tuple] = []

    async def head(self, pool: str):
        return self._head

    async def record_applied(self, pool: str, instance_id: str, **kwargs) -> bool:
        if self.error is not None:
            raise self.error
        self.applied.append((pool, instance_id, kwargs))
        return True


class FakePool:
    def __init__(
        self,
        name: str,
        storage: FakeStorage,
        *,
        coordination: FakeCoordination | None = None,
        started: bool = True,
        control_ready: bool = True,
        config_version: int = 0,
        adapter_manifest_id: str | None = None,
        config_store: FakeConfigStore | None = None,
    ) -> None:
        self.name = name
        self.storage = storage
        self._coordination = coordination or FakeCoordination()
        self.started = started
        self._control_ready = control_ready
        self._config_version = config_version
        self._adapter_manifest_id = adapter_manifest_id
        self._config_store = config_store


class FakePurser:
    instance_id = "instance-1"

    def __init__(self, pools: list[FakePool] | None = None) -> None:
        self.pools = {pool.name: pool for pool in (pools or [])}

    async def pool_names(self) -> list[str]:
        return list(self.pools)

    async def get_pool(self, name: str) -> FakePool:
        return self.pools[name]


async def test_readiness_cache_and_total_timeout(monkeypatch) -> None:
    checker = ReadinessChecker(FakePurser())
    first = await checker.check()
    second = await checker.check()
    assert second == first
    assert second is not first

    async def slow(checks) -> None:
        await asyncio.sleep(1.0)

    monkeypatch.setattr(readiness_module, "_TOTAL_TIMEOUT", 0.01)
    monkeypatch.setattr(checker, "_run", slow)
    report = await checker.check(force=True)
    assert report["status"] == "not_ready"
    assert any(
        item["name"] == "budget" and item["status"] == "error"
        for item in report["checks"]
    )


async def test_check_storage_probe_errors_skew_and_backlog() -> None:
    checker = ReadinessChecker(FakePurser())
    checks: list = []
    failing = FakeStorage(probe_error=RuntimeError("probe down"))
    await checker._check_storage(checks, failing)
    assert checks[-1]["status"] == "error"
    assert "probe down" in checks[-1]["detail"]["error"]

    checks = []
    wrong_schema = FakeStorage(probe={"schema_version": 999, "clock_skew": 0.0})
    await checker._check_storage(checks, wrong_schema)
    assert checks[-1]["status"] == "error"
    assert checks[-1]["detail"]["expected"] == readiness_module.SCHEMA_VERSION

    checks = []
    warning = FakeStorage(probe={"schema_version": readiness_module.SCHEMA_VERSION, "clock_skew": 2.0, "pending_intents": 0})
    await checker._check_storage(checks, warning)
    assert checks[-1]["status"] == "warning"

    checks = []
    backlog = FakeStorage(
        probe={"schema_version": readiness_module.SCHEMA_VERSION, "clock_skew": 6.0, "pending_intents": 1001}
    )
    await checker._check_storage(checks, backlog)
    assert checks[0]["status"] == "error"
    assert checks[1]["name"].endswith(".backlog")
    assert checks[1]["status"] == "warning"


async def test_check_pool_binding_config_adapter_and_heartbeat_paths() -> None:
    checker = ReadinessChecker(FakePurser())
    checks: list = []
    state_error = FakeStorage(state_error=RuntimeError("binding read failed"))
    await checker._check_pool(checks, FakePool("p1", state_error))
    assert checks[-1]["name"] == "pool.p1.binding"
    assert checks[-1]["status"] == "error"

    checks = []
    missing_binding = FakeStorage(state={"protocol_version": 0})
    await checker._check_pool(checks, FakePool("p2", missing_binding))
    assert checks[-1]["detail"]["reason"] == "missing binding"

    checks = []
    future_protocol = FakeStorage(state={"protocol_version": 3})
    await checker._check_pool(checks, FakePool("p3", future_protocol))
    assert checks[-1]["name"] == "pool.p3.binding"
    assert checks[-1]["detail"]["protocol_version"] == 3

    checks = []
    mismatch_storage = FakeStorage(
        state={
            "protocol_version": 2,
            "config_version": 7,
            "adapter_manifest_id": "f" * 64,
        }
    )
    config_store = FakeConfigStore(head={"pool": "p4", "current_version": 7})
    pool = FakePool(
        "p4",
        mismatch_storage,
        config_version=2,
        adapter_manifest_id=None,
        config_store=config_store,
    )
    await checker._check_pool(checks, pool)
    names = {item["name"]: item for item in checks}
    assert names["pool.p4.config"]["status"] == "error"
    assert names["pool.p4.adapter"]["status"] == "error"
    assert names["pool.p4.heartbeat"]["status"] == "ok"
    assert config_store.applied
    assert config_store.applied[0][2]["config_version"] == 2

    checks = []
    heartbeat_error = FakeStorage(heartbeat_error=RuntimeError("heartbeat write failed"))
    await checker._check_pool(checks, FakePool("p5", heartbeat_error))
    assert checks[-1]["name"] == "pool.p5.heartbeat"
    assert checks[-1]["status"] == "error"
    assert "heartbeat write failed" in checks[-1]["detail"]["error"]

    checks = []
    not_ready = FakeStorage()
    await checker._check_pool(
        checks,
        FakePool("p6", not_ready, started=False, control_ready=False),
    )
    assert checks[0]["status"] == "error"
    assert checks[0]["detail"]["started"] is False
    assert not_ready.recorded
    assert not_ready.recorded[0][2]["status"] == "starting"


async def test_check_coordination_unreachable_and_legacy_ephemeral() -> None:
    checker = ReadinessChecker(FakePurser())
    checks: list = []
    await checker._check_coordination(checks, FakeCoordination(ok=False))
    assert checks[-1]["status"] == "error"
    assert checks[-1]["detail"]["reachable"] is False

    checks = []
    ephemeral = FakeStorage(state={"protocol_version": 0}, path=":memory:")
    await checker._check_pool(checks, FakePool("p7", ephemeral))
    names = {item["name"]: item for item in checks}
    assert names["pool.p7.binding"]["status"] == "skipped"
    assert names["pool.p7.heartbeat"]["status"] == "ok"

    checks = []
    old_protocol = FakeStorage(state={"protocol_version": 1})
    await checker._check_pool(checks, FakePool("p8", old_protocol))
    names = {item["name"]: item for item in checks}
    assert names["pool.p8.protocol"]["status"] == "warning"
    assert names["pool.p8.heartbeat"]["status"] == "ok"
