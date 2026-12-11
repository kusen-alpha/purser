from __future__ import annotations

import asyncio
import json
import time
import uuid
from types import SimpleNamespace
from typing import Any

import fakeredis
import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from purser.backends.coordination import RedisCoordination
from purser.backends.sqlite import SqliteStorage
from purser.control.reporting import (
    ControlSql,
    EventService,
    ReportingService,
    insert_durable_event,
)
from purser.control.validation_store import ValidationStore
from purser.core.events import EventBus, EventCursorGap, EventWakeup
from purser.core.health import HealthReport
from purser.pool.validation import DurableValidationRunner
from purser.ui.context import UiContext
from purser.ui.routers.maintenance import build as build_maintenance_router
from purser.ui.routers.meta import build as build_meta_router

ADMIN = {"Authorization": "Bearer admin-key"}


@pytest.fixture
async def sqlite_storage(tmp_path):
    storage = SqliteStorage(path=str(tmp_path / "phase5.db"))
    yield storage
    await storage.close()


@pytest.fixture
async def redis_coordination():
    client = fakeredis.aioredis.FakeRedis()
    coordination = RedisCoordination(client=client)
    yield coordination
    await client.aclose()


async def _add_event(
    storage: SqliteStorage, pool: str, type_: str = "probe", data: Any = None
) -> int:
    async with ControlSql(storage).transaction(write=True) as tx:
        return await insert_durable_event(
            tx, pool, type_, data={"value": data} if data is not None else {}
        )


async def _execute(storage: SqliteStorage, sql: str, params: tuple[Any, ...] = ()) -> None:
    def run() -> None:
        with storage._conn:
            storage._conn.execute(sql, params)

    await storage._run_blocking(run)


async def test_global_event_cursor_interleaves_pools_and_detects_real_gaps(
    sqlite_storage, redis_coordination
):
    service = EventService(sqlite_storage, redis_coordination)
    first = await _add_event(sqlite_storage, "p")
    await _add_event(sqlite_storage, "q")
    third = await _add_event(sqlite_storage, "p")

    page = await service.history("p", after_seq=first, limit=10)
    assert [event["seq"] for event in page["events"]] == [third]
    assert page["cursor"] == third
    assert page["oldest_seq"] == first
    assert page["latest_seq"] == third
    assert page["events"][0]["ts"] == page["events"][0]["created_at"]

    # A cursor consumed by another pool is valid for this pool.
    assert (await service.history("p", after_seq=third - 1))["cursor"] == third
    empty = await service.history("p", after_seq=first, types={"missing"})
    assert empty["events"] == [] and empty["cursor"] == third

    await _execute(sqlite_storage, "DELETE FROM pool_events WHERE seq <= ?", (third - 1,))
    with pytest.raises(EventCursorGap) as caught:
        await service.history("p", after_seq=first)
    assert caught.value.oldest_seq == third
    # oldest-1 is the exact resume cursor and has not lost a retained event.
    assert (await service.history("p", after_seq=third - 1))["cursor"] == third


async def test_redis_wake_is_only_a_hint_and_memory_wait_is_bounded(
    sqlite_storage, redis_coordination
):
    wake = EventWakeup(redis_coordination)
    raw = redis_coordination._client.pubsub()
    try:
        await raw.subscribe("purser:cp:v2:{p}:wake")
        await wake.publish("p", 7)
        message = None
        for _ in range(5):
            message = await raw.get_message(ignore_subscribe_messages=True, timeout=0.2)
            if message is not None:
                break
        assert message is not None
        assert json.loads(message["data"]) == {"pool": "p", "seq": 7}
    finally:
        await raw.aclose()

    started = time.monotonic()
    await asyncio.wait_for(wake.wait("p", timeout=0.05), timeout=0.3)
    assert time.monotonic() - started < 0.3

    class Memory:
        pass

    started = time.monotonic()
    await EventWakeup(Memory()).wait("p", timeout=0.05)
    assert time.monotonic() - started >= 0.04


async def test_durable_sse_uses_ids_and_explicit_gap_event(
    sqlite_storage, redis_coordination
):
    service = EventService(sqlite_storage, redis_coordination)
    seq = await _add_event(sqlite_storage, "p", "lease_acquired")
    checks = 0

    async def disconnected() -> bool:
        nonlocal checks
        checks += 1
        return checks > 2

    chunks = [
        chunk
        async for chunk in service.stream("p", after_seq=0, disconnected=disconnected)
    ]
    assert chunks[0].startswith(f"id: {seq}\ndata: ")
    event = json.loads(chunks[0].split("data: ", 1)[1])
    assert event["event_id"] and event["created_at"] == event["ts"]

    await _execute(sqlite_storage, "DELETE FROM pool_events")
    checks = 0
    gaps = [
        chunk
        async for chunk in service.stream("p", after_seq=seq, disconnected=disconnected)
    ]
    assert gaps[0].startswith("event: cursor_gap\n")


async def _fact(
    storage: SqliteStorage,
    *,
    token: str,
    released_at: float,
    consumer: str | None = "alice",
    target: str | None = None,
    outcome: str = "ok",
    used: int = 1,
    pool: str = "p",
) -> None:
    def insert() -> None:
        storage._conn.execute(
            "INSERT INTO usage_facts "
            "(id, pool, token, kind, rid, consumer, target, outcome, used, slots, "
            "started_at, released_at, duration_ms, intent_id, rolled_up_at) "
            "VALUES (?, ?, ?, 'fakecheck', ?, ?, ?, ?, ?, 1, ?, ?, 10, ?, NULL)",
            (
                str(uuid.uuid5(uuid.NAMESPACE_URL, f"purser:{pool}:{token}")),
                pool,
                token,
                f"r-{token}",
                consumer,
                target,
                outcome,
                used,
                released_at - 5,
                released_at,
                f"intent-{token}",
            ),
        )
        storage._conn.commit()

    await storage._run_blocking(insert)


async def _holding(
    storage: SqliteStorage,
    *,
    token: str,
    consumer: str,
    slots: int = 1,
    pool: str = "p",
) -> None:
    def insert() -> None:
        storage._conn.execute(
            "INSERT INTO consumer_holdings "
            "(pool, rid, token, consumer, slots, status, started_at, expires_at, "
            "heartbeat_at, intent_id, resource_fence) "
            "VALUES (?, ?, ?, ?, ?, 'active', 1, 9999, 1, ?, 1)",
            (pool, f"r-{token}", token, consumer, slots, f"intent-{token}"),
        )
        storage._conn.commit()

    await storage._run_blocking(insert)


async def test_usage_aggregation_is_transactional_and_idempotent(sqlite_storage):
    await _fact(sqlite_storage, token="a", released_at=100, used=2)
    await _fact(
        sqlite_storage,
        token="b",
        released_at=200,
        consumer=None,
        target="site",
        outcome="captcha",
    )
    service = ReportingService(sqlite_storage)
    assert (await service.aggregate_usage())["processed"] == 2
    assert (await service.aggregate_usage())["processed"] == 0

    async with ControlSql(sqlite_storage).transaction() as tx:
        facts = await tx.fetch_all("SELECT * FROM usage_facts ORDER BY token")
        rollups = await tx.fetch_all(
            "SELECT * FROM usage_rollups WHERE dimension = 'consumer' "
            "ORDER BY dimension_key"
        )
    assert all(fact["rolled_up_at"] is not None for fact in facts)
    assert [(row["dimension_key"], row["releases"], row["used"]) for row in rollups] == [
        ("(anonymous)", 1, 1),
        ("alice", 1, 2),
    ]
    outcomes = {row["dimension_key"]: json.loads(row["outcomes_json"]) for row in rollups}
    assert outcomes == {"(anonymous)": {"captcha": 1}, "alice": {"ok": 1}}

    await _holding(sqlite_storage, token="live", consumer="alice", slots=3)
    report = await service.report_usage(names=["p"], group_by="consumer")
    assert report["source"] == "database"
    assert report["totals"] == {
        "releases": 2,
        "used": 3,
        "slots": 2,
        "outcomes": {"ok": 1, "captcha": 1},
    }
    assert report["active"]["groups"] == [{"key": "alice", "leases": 1, "slots": 3}]
    assert report["pools"][0]["active_leases"] == 1
    assert report["watermark"] == 200
    assert report["pending_facts"] == 0


async def test_usage_aggregation_crash_rolls_back_fact_and_rollup(
    sqlite_storage, monkeypatch
):
    await _fact(sqlite_storage, token="a", released_at=100)
    await _fact(sqlite_storage, token="b", released_at=200)
    from purser.control.reporting import _SqliteTransaction

    original = _SqliteTransaction.execute
    updates = 0

    async def interrupted(self, sql, params=()):
        nonlocal updates
        if sql.startswith("UPDATE usage_facts SET rolled_up_at"):
            updates += 1
            if updates == 2:
                raise RuntimeError("crash before commit")
        return await original(self, sql, params)

    monkeypatch.setattr(_SqliteTransaction, "execute", interrupted)
    with pytest.raises(RuntimeError, match="crash"):
        await ReportingService(sqlite_storage).aggregate_usage()
    monkeypatch.undo()
    async with ControlSql(sqlite_storage).transaction() as tx:
        facts = await tx.fetch_all("SELECT rolled_up_at FROM usage_facts")
        rollups = await tx.fetch_all("SELECT * FROM usage_rollups")
    assert all(row["rolled_up_at"] is None for row in facts)
    assert rollups == []


async def _claim(store: ValidationStore, owner: str, *, now: float, job_id="job"):
    item = await store.claim_item("p", owner, job_id=job_id, now=now)
    assert item is not None
    assert await store.mark_running(
        "p",
        job_id,
        item["rid"],
        owner,
        owner_generation=item["owner_generation"],
        fence=item["fence"],
        now=now,
    )
    return item


async def test_validation_cancel_takeover_and_fenced_result(sqlite_storage):
    store = ValidationStore(sqlite_storage)
    created = await store.create_job("p", "job", ["r1", "r2", "r3"], "operator", now=1)
    assert created["status"] == "queued" and created["total"] == 3
    duplicate = await store.create_job("p", "job", ["r1", "r2", "r3"], "other", now=2)
    assert duplicate["total"] == 3

    first = await _claim(store, "owner-a", now=10)
    cancelled = await store.cancel_job("p", "job", now=11)
    assert cancelled is not None
    assert cancelled["status"] == "cancelling"
    assert cancelled["done"] == 2 and cancelled["skipped"] == 2
    items = {item["rid"]: item for item in await store.job_items("p", "job")}
    assert items["r1"]["status"] == "running"
    assert items["r2"]["status"] == items["r3"]["status"] == "cancelled"

    assert not await store.complete_item(
        "p", "job", "r1", "owner-a",
        owner_generation=first["owner_generation"], fence=first["fence"] + 1,
        alive=True,
    )
    # Expired in-flight work is claimed by another instance with a new
    # generation/fence; the old writer can no longer persist its result.
    second = await store.claim_item("p", "owner-b", job_id="job", now=100)
    assert second is not None and second["rid"] == "r1"
    assert second["attempt"] == 2
    assert second["owner_generation"] == first["owner_generation"] + 1
    assert second["fence"] == first["fence"] + 1
    assert await store.mark_running(
        "p", "job", "r1", "owner-b",
        owner_generation=second["owner_generation"], fence=second["fence"], now=100,
    )
    assert not await store.complete_item(
        "p", "job", "r1", "owner-a",
        owner_generation=first["owner_generation"], fence=first["fence"], alive=True,
    )
    assert await store.complete_item(
        "p", "job", "r1", "owner-b",
        owner_generation=second["owner_generation"], fence=second["fence"], alive=True,
    )
    final = await store.get_job("p", "job")
    assert final is not None
    assert final["status"] == "cancelled"
    assert final["done"] == final["total"] == 3
    assert final["alive"] == 1 and final["skipped"] == 2
    assert (await store.cancel_job("p", "job"))["cancelled"] is False


async def test_external_probe_is_at_least_once_after_cancelled_worker(sqlite_storage):
    store = ValidationStore(sqlite_storage)
    await store.create_job("p", "job", ["r1"], "operator", now=1)
    calls: list[int] = []

    async def probe(rid: str, attempt: int) -> HealthReport:
        assert rid == "r1"
        calls.append(attempt)
        if len(calls) == 1:
            raise asyncio.CancelledError
        return HealthReport.ok()

    first = DurableValidationRunner(
        store, owner_id="owner-a", probe=probe, lease_seconds=0.01
    )
    with pytest.raises(asyncio.CancelledError):
        await first.run_once("p")
    assert calls == [1]
    await asyncio.sleep(0.02)
    second = DurableValidationRunner(
        store, owner_id="owner-b", probe=probe, lease_seconds=1
    )
    assert await second.run_once("p")
    assert calls == [1, 2]
    final = await store.get_job("p", "job")
    assert final is not None and final["status"] == "completed" and final["alive"] == 1


async def test_v2_rest_global_history_410_and_async_validation_routes(
    sqlite_storage, redis_coordination
):
    storage = sqlite_storage
    await _execute(
        storage,
        "INSERT INTO pool_bindings "
        "(pool, storage_kind, coordination_kind, coordination_id, claim_token, "
        "updated_at, protocol_version) VALUES ('p', 'sqlite', 'redis', 'id', 'token', 1, 2)",
    )
    pool = SimpleNamespace(
        storage=storage,
        _coordination=redis_coordination,
        bus=EventBus(),
        validate_jobs=lambda: [],
        validate_job=lambda job_id: None,
        cancel_validate_job=lambda job_id: None,
    )
    async def _get_pool(name, default=None):
        return pool if name == "p" else default

    async def _pool_names():
        return ["p"]

    ps = SimpleNamespace(
        get_pool=_get_pool,
        pool_names=_pool_names,
        audit=SimpleNamespace(record=lambda **kwargs: None),
    )
    ctx = UiContext(ps, api_key="admin-key", readonly_key="ro-key")
    app = FastAPI()
    app.include_router(build_maintenance_router(ctx))
    app.include_router(build_meta_router(ctx))
    store = ValidationStore(storage)
    await store.create_job("p", "job", ["r1", "r2"], "operator")
    first = await _add_event(storage, "p")
    await _add_event(storage, "q")
    latest = await _add_event(storage, "p")
    await _fact(storage, token="report", released_at=1234, consumer="db-consumer")
    await ReportingService(storage).aggregate_usage()
    await _holding(storage, token="active", consumer="db-consumer", slots=2)
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as client:
        history = await client.get(
            "/pools/p/events/history", params={"after_seq": first}, headers=ADMIN
        )
        assert history.status_code == 200
        assert history.json()["cursor"] == latest
        assert [row["seq"] for row in history.json()["events"]] == [latest]

        listed = await client.get("/pools/p/validate-jobs", headers=ADMIN)
        assert listed.status_code == 200
        assert listed.json()["jobs"][0]["status"] == "queued"
        denied = await client.post(
            "/pools/p/validate-jobs/job/cancel",
            headers={"Authorization": "Bearer ro-key"},
        )
        assert denied.status_code == 403
        cancelled = await client.post(
            "/pools/p/validate-jobs/job/cancel", headers=ADMIN
        )
        assert cancelled.status_code == 200
        assert cancelled.json()["status"] == "cancelled"
        assert cancelled.json()["skipped"] == 2

        report = await client.get("/reports/usage", headers=ADMIN)
        assert report.status_code == 200
        body = report.json()
        assert body["source"] == "database"
        assert body["totals"]["releases"] == 1
        assert body["totals"]["used"] == 1
        assert body["watermark"] == 1234
        assert body["pending_facts"] == 0
        assert body["active"]["groups"] == [
            {"key": "db-consumer", "leases": 1, "slots": 2}
        ]
        assert body["pools"][0]["active_leases"] == 1

        await _execute(storage, "DELETE FROM pool_events WHERE seq <= ?", (latest,))
        gap = await client.get(
            "/pools/p/events/history", params={"after_seq": first}, headers=ADMIN
        )
        assert gap.status_code == 410
        assert gap.json()["detail"]["resume_from"] == latest
        # Last-Event-ID is parsed before SSE starts, so this is also a real
        # HTTP 410 rather than a 200 stream carrying an error frame.
        stream_gap = await client.get(
            "/pools/p/events",
            params={"after_seq": 0},
            headers={**ADMIN, "Last-Event-ID": str(first)},
        )
        assert stream_gap.status_code == 410
