"""Regression suite for the hardening pass (P0/P1 defects).

Every test here pins a defect that was reproduced during the backtest audit:
quota reset consistency, storage CAS, audit-chain forking, key rotation,
duplicate/lost lease slot accounting, state-machine bypass, API input
validation, SSE hygiene, scheduler independence, config validation and
cross-instance idempotency.
"""

from __future__ import annotations

import asyncio
import copy
import json
import logging
import sqlite3
import time
from dataclasses import asdict, replace

import fakeredis
import pytest
from conftest import FakeChecker, seed

from purser import Purser
from purser.backends.base import TransitionResult
from purser.backends.memory import MemoryStorage
from purser.backends.sqlite import SqliteStorage
from purser.config import PoolConfig
from purser.core.audit import AuditLog
from purser.core.events import EventBus
from purser.core.resource import AcquireRequest, Lease, Resource
from purser.core.scheduler import PeriodicScheduler
from purser.core.state import ResourceState
from purser.crypto import SecretCodec
from purser.errors import (
    BadConfig,
    BadPayload,
    BadState,
    LeaseConflict,
    VersionConflict,
)
from purser.idempotency import RedisIdempotencyStore

HEAD = {"Authorization": "Bearer admin-key"}


def make_resource(rid: str, **kwargs: object) -> Resource:
    payload = {"host": "127.0.0.1", "port": 8080}
    payload.update(kwargs.pop("payload", {}))  # type: ignore[arg-type]
    return Resource(
        id=rid,
        kind="fakecheck",
        payload=payload,
        state=ResourceState.NEW,
        **kwargs,  # type: ignore[arg-type]
    )


# -- quota reset -----------------------------------------------------------


async def test_quota_reset_is_not_reapplied_within_same_day(make_pool):
    pool = (await make_pool(quota_limit=1))
    [rid] = await seed(pool, n=1)

    lease = await pool.acquire(
        AcquireRequest(consumer="c", target="site1", timeout=2.0)
    )
    await pool.release(lease, used=1)
    res = await pool.get(rid)
    assert res is not None and res.state is ResourceState.QUOTA_EXHAUSTED

    assert (await pool.admin.maintain("quota_reset"))["quota_reset"] == 1
    res = await pool.get(rid)
    assert res is not None and res.state is ResourceState.IDLE
    assert res.quota is not None and res.quota.used == 0
    assert res.quota.reset_at is not None and res.quota.reset_at > time.time()

    lease = await pool.acquire(
        AcquireRequest(consumer="c", target="site1", timeout=2.0)
    )
    await pool.release(lease, used=1)
    res = await pool.get(rid)
    assert res is not None and res.state is ResourceState.QUOTA_EXHAUSTED

    # Same day: reset_daily() refuses, so the resource must stay exhausted
    # instead of being flipped to IDLE with spent quota (which used to make
    # the next acquire fail with PoolExhausted).
    assert (await pool.admin.maintain("quota_reset"))["quota_reset"] == 0
    res = await pool.get(rid)
    assert res is not None and res.state is ResourceState.QUOTA_EXHAUSTED
    assert res.quota is not None and res.quota.used == 1


# -- storage CAS / import --------------------------------------------------


async def _backend(storage_kind: str, tmp_path) -> object:
    if storage_kind == "memory":
        return MemoryStorage()
    return SqliteStorage(path=str(tmp_path / "cas.db"))


async def test_put_expected_version_guards_stale_writes(storage_kind, tmp_path):
    backend = await _backend(storage_kind, tmp_path)
    stored = await backend.put("p", make_resource("r1"))  # type: ignore[attr-defined]
    assert stored.version == 1

    with pytest.raises(VersionConflict):
        await backend.put("p", make_resource("r1"), expected_version=0)  # type: ignore[attr-defined]

    updated = await backend.put(  # type: ignore[attr-defined]
        "p", make_resource("r1", payload={"host": "10.0.0.2"}), expected_version=1
    )
    assert updated.version == 2 and updated.payload["host"] == "10.0.0.2"

    with pytest.raises(VersionConflict):
        await backend.put(  # type: ignore[attr-defined]
            "p", make_resource("r1"), expected_version=1
        )


async def test_import_retries_after_stale_snapshot(make_pool, monkeypatch):
    pool = (await make_pool())
    [rid] = await seed(pool, n=1)
    snapshot = await pool.storage.get(pool.name, rid)
    assert snapshot is not None

    # Another writer bumps the stored version after we took our snapshot.
    await pool.storage.put(pool.name, copy.deepcopy(snapshot))
    bumped = await pool.storage.get(pool.name, rid)
    assert bumped is not None
    baseline = bumped.version
    real_get = pool.storage.get
    injected = {"done": False}
    expected_rid = rid

    async def stale_get(name: str, rid: str):
        if name == pool.name and rid == expected_rid and not injected["done"]:
            injected["done"] = True
            return snapshot
        return await real_get(name, rid)

    monkeypatch.setattr(pool.storage, "get", stale_get)
    report = await pool.upsert(
        [{"id": rid, "host": "10.9.9.9", "port": 1}],
        import_validate="none",
    )
    assert injected["done"] is True
    assert report.updated == 1 and report.imported == 0
    res = await pool.get(rid)
    assert res is not None and res.version == baseline + 1
    assert res.payload["host"] == "10.9.9.9"


# -- audit chain -----------------------------------------------------------


def test_audit_chain_survives_concurrent_instances(tmp_path):
    db = str(tmp_path / "audit.db")
    a = AuditLog(sqlite_path=db)
    b = AuditLog(sqlite_path=db)
    try:
        a.record(operator="a", action="one")
        b.record(operator="b", action="two")
        a.record(operator="a", action="three")
    finally:
        a.close()
        b.close()

    reader = AuditLog(sqlite_path=db)
    try:
        entries = reader.entries()
        assert [(e.seq, e.action) for e in entries] == [
            (1, "one"),
            (2, "two"),
            (3, "three"),
        ]
        assert [e.prev_hash for e in entries] == [
            "",
            entries[0].digest,
            entries[1].digest,
        ]
        assert reader.verify()
    finally:
        reader.close()


def test_audit_detects_on_disk_tampering(tmp_path):
    db = str(tmp_path / "audit.db")
    log = AuditLog(sqlite_path=db)
    log.record(operator="a", action="one")
    log.close()

    conn = sqlite3.connect(db)
    try:
        conn.execute("UPDATE audit_log SET reason = 'forged' WHERE seq = 1")
        conn.commit()
    finally:
        conn.close()

    reader = AuditLog(sqlite_path=db)
    try:
        assert not reader.verify()
    finally:
        reader.close()


# -- crypto ----------------------------------------------------------------


def test_secret_codec_rejects_short_keys():
    with pytest.raises(BadConfig):
        SecretCodec(key=b"too-short")


def test_secret_codec_honours_key_id_and_rotation():
    old = SecretCodec(key=b"a" * 32, key_id="1")
    stored = old.encrypt_payload({"password": "s3cret"}, ("password",))
    assert stored["_enc"]["password"]["k"] == "1"

    rotated = SecretCodec(
        key=b"b" * 32, key_id="2", previous_keys={"1": b"a" * 32}
    )
    assert rotated.decrypt_payload(stored, ("password",)) == {"password": "s3cret"}

    unknown = SecretCodec(key=b"b" * 32, key_id="2")
    with pytest.raises(BadPayload):
        unknown.decrypt_payload(stored, ("password",))


def test_mysql_secret_fields_require_explicit_key():
    ps = Purser(storage="mysql", mysql_url="mysql://user:pass@localhost/db")
    ps._register_adapter(FakeChecker())
    try:
        with pytest.raises(BadConfig):
            ps._create_pool(
                "p", "fakecheck", storage="mysql", secret_fields=("password",)
            )
    finally:
        ps.audit.close()


def test_sqlite_storage_requires_explicit_path():
    ps = Purser(storage="sqlite")
    ps._register_adapter(FakeChecker())
    try:
        with pytest.raises(BadConfig):
            ps._create_pool("p", "fakecheck")
    finally:
        ps.audit.close()


# -- lease accounting ------------------------------------------------------


async def test_concurrent_release_returns_slots_once(make_pool):
    pool = (await make_pool(max_slots=1))
    [rid] = await seed(pool, n=1)
    lease = await pool.acquire(AcquireRequest(consumer="c"))
    results = await asyncio.gather(
        pool.release(lease), pool.release(lease), return_exceptions=True
    )
    assert results == [True, True]
    res = await pool.get(rid)
    assert res is not None and res.slots.used_slots == 0

    again = await pool.acquire(AcquireRequest(consumer="c2", timeout=0.2))
    await pool.release(again)


async def test_lost_lease_returns_storage_slots(make_pool):
    pool = (await make_pool(max_slots=1))
    [rid] = await seed(pool, n=1)
    lease = await pool.acquire(AcquireRequest(consumer="c", use_limit=1))
    lease.used = 1

    await pool._lease.on_lost(lease)

    res = await pool.get(rid)
    assert res is not None and res.slots.used_slots == 0
    assert await pool._coordination.get_lease(pool.name, lease.token) is None
    again = await pool.acquire(AcquireRequest(consumer="c2", timeout=0.2))
    assert again.rid == rid
    await pool.release(again)


async def test_release_restores_token_when_storage_rejects(make_pool, monkeypatch):
    pool = (await make_pool())
    [rid] = await seed(pool, n=1)
    lease = await pool.acquire(AcquireRequest(consumer="c"))
    real = pool.storage.transition_release
    calls = {"n": 0}

    async def failing(name: str, rid: str, slots: int):
        calls["n"] += 1
        if calls["n"] == 1:
            return TransitionResult(ok=False)
        return await real(name, rid, slots)

    monkeypatch.setattr(pool.storage, "transition_release", failing)
    with pytest.raises(LeaseConflict):
        await pool.release(lease)
    held = await pool._coordination.get_lease(pool.name, lease.token)
    assert held is not None  # token restored, no orphaned slot

    assert await pool.release(lease) is True
    res = await pool.get(rid)
    assert res is not None and res.slots.used_slots == 0
    again = await pool.acquire(AcquireRequest(consumer="c2", timeout=0.2))
    await pool.release(again)


# -- state machine ---------------------------------------------------------


async def test_set_state_rejects_unlisted_source(make_pool):
    pool = (await make_pool())
    await pool.upsert(
        [{"id": "new-1", "host": "10.0.0.1", "port": 1}],
        import_validate="none",
    )
    res = await pool.get("new-1")
    assert res is not None and res.state is ResourceState.NEW
    with pytest.raises(BadState):
        await pool.admin.set_state(
            "new-1",
            target=ResourceState.SUSPENDED,
            operator="ops",
            reason="not allowed from NEW",
        )


async def test_admin_archive_from_idle(make_pool):
    pool = (await make_pool())
    [rid] = await seed(pool, n=1)
    await pool.admin.set_state(
        rid, target=ResourceState.ARCHIVED, operator="ops", reason="delete"
    )
    res = await pool.get(rid)
    assert res is not None and res.state is ResourceState.ARCHIVED


# -- API input validation --------------------------------------------------


def test_api_rejects_unhashable_tags_and_bad_rid(make_client):
    client, _ = make_client()
    client.post("/pools", json={"name": "px", "kind": "fakecheck"}, headers=HEAD)
    client.post(
        "/pools/px/resources",
        json={"records": [{"id": "r1"}], "import_validate": "on_import"},
        headers=HEAD,
    )
    bad_tags = client.post(
        "/pools/px/leases", json={"tags": [{}, {}]}, headers=HEAD
    )
    assert bad_tags.status_code == 422
    bad_rid = client.post(
        "/pools/px/leases", json={"rid": {}}, headers=HEAD
    )
    assert bad_rid.status_code == 422


def test_api_release_validates_used(make_client):
    client, _ = make_client()
    client.post("/pools", json={"name": "px", "kind": "fakecheck"}, headers=HEAD)
    client.post(
        "/pools/px/resources",
        json={"records": [{"id": "r1"}], "import_validate": "on_import"},
        headers=HEAD,
    )
    lease = client.post(
        "/pools/px/leases", json={"consumer": "c"}, headers=HEAD
    ).json()["leases"][0]
    bad = client.request(
        "DELETE",
        f"/pools/px/leases/{lease['token']}",
        content=json.dumps({"used": "abc"}),
        headers={**HEAD, "Content-Type": "application/json"},
    )
    assert bad.status_code == 422


def test_api_recall_validates_batch_and_action(make_client):
    client, _ = make_client()
    client.post("/pools", json={"name": "px", "kind": "fakecheck"}, headers=HEAD)
    missing = client.post("/pools/px/recall", json={"action": "requalify"}, headers=HEAD)
    assert missing.status_code == 422
    unknown = client.post(
        "/pools/px/recall", json={"batch_id": "b1", "action": "explode"}, headers=HEAD
    )
    assert unknown.status_code == 422


def test_api_delete_archives_idle_resource(make_client):
    client, _ = make_client()
    client.post("/pools", json={"name": "px", "kind": "fakecheck"}, headers=HEAD)
    client.post(
        "/pools/px/resources",
        json={"records": [{"id": "r1"}], "import_validate": "on_import"},
        headers=HEAD,
    )
    resp = client.request("DELETE", "/pools/px/resources/r1", headers=HEAD)
    assert resp.status_code == 200
    assert resp.json()["state"] == "archived"
    detail = client.get("/pools/px/resources/r1", headers=HEAD).json()
    assert detail["state"] == "archived"


# -- events / SSE ----------------------------------------------------------


async def test_event_history_limit_advances_the_cursor():
    bus = EventBus()
    for i in range(300):
        bus.publish(f"e{i}", "p")

    page = bus.history(0, limit=100)
    assert [e.seq for e in page[:2]] == [1, 2]
    assert page[-1].seq == 100
    page2 = bus.history(page[-1].seq, limit=100)
    assert page2[0].seq == 101 and page2[-1].seq == 200


async def test_lease_events_do_not_leak_tokens(make_pool, purser):
    await purser.start()
    seen = []
    purser.bus.subscribe(lambda event: seen.append(event))
    pool = (await make_pool())
    await seed(pool, n=1)
    lease = await pool.acquire(AcquireRequest(consumer="c"))
    await pool.release(lease)
    await asyncio.sleep(0.1)
    assert any(event.type == "lease_acquired" for event in seen)
    assert all("token" not in event.data for event in seen)


async def test_sse_filters_by_pool(make_client):
    # TestClient buffers whole responses, so an endless SSE stream never
    # returns. Drive the ASGI app directly and disconnect after the signal.
    client, ps = make_client()
    client.post("/pools", json={"name": "pa", "kind": "fakecheck"}, headers=HEAD)
    client.post("/pools", json={"name": "pb", "kind": "fakecheck"}, headers=HEAD)
    (await ps.get_pool("pb")).bus.publish("noise", "pb", rid="x")
    (await ps.get_pool("pa")).bus.publish("signal", "pa", rid="r1")

    payloads: list[dict] = []
    finished = asyncio.Event()
    sent_request = False

    async def receive() -> dict:
        nonlocal sent_request
        if not sent_request:
            sent_request = True
            return {"type": "http.request", "body": b"", "more_body": False}
        await finished.wait()
        return {"type": "http.disconnect"}

    async def send(message: dict) -> None:
        if message["type"] != "http.response.body":
            return
        for line in message.get("body", b"").decode().splitlines():
            if not line.startswith("data:"):
                continue
            payload = json.loads(line[5:].strip())
            payloads.append(payload)
            if payload["type"] == "signal":
                finished.set()

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": "/pools/pa/events",
        "raw_path": b"/pools/pa/events",
        "query_string": b"",
        "root_path": "",
        "headers": [(b"authorization", b"Bearer admin-key")],
        "client": ("testclient", 50000),
        "server": ("testserver", 80),
    }
    await asyncio.wait_for(client.app(scope, receive, send), timeout=10)
    assert payloads
    assert all(item["pool"] == "pa" for item in payloads)
    assert all("token" not in item["data"] for item in payloads)


# -- scheduler / config ----------------------------------------------------


async def test_scheduler_tasks_run_independently():
    scheduler = PeriodicScheduler()
    counts = {"slow": 0, "fast": 0}

    async def slow() -> None:
        counts["slow"] += 1
        await asyncio.sleep(1.0)

    async def fast() -> None:
        counts["fast"] += 1

    scheduler.add("slow", 0.01, slow)
    scheduler.add("fast", 0.05, fast)
    await scheduler.start()
    try:
        await asyncio.sleep(0.35)
    finally:
        await scheduler.stop()
    assert counts["slow"] >= 1
    assert counts["fast"] >= 3


@pytest.mark.parametrize(
    "overrides",
    [
        {"heartbeat_interval": 0},
        {"validate_workers": 0},
        {"usage_quota": -1},
        {"max_lease_duration": float("nan")},
        {"expires_in": -5},
        {"unban_after": -1},
        {"quota_limit": 0},
        {"expire_policy": "bogus"},
        {"expired_retention": -1},
        {"expired_retention": float("nan")},
        {"requalify_on_release": "yes"},
        {"scheduler_intervals": {"quota_reset": 0}},
        {"scheduler": "bogus"},
        {"drain_timeout": -1},
        {"preempt_threshold": "5"},
        {"fail_open": "yes"},
        {"preemptible": 1},
    ],
)
def test_invalid_pool_config_is_rejected(overrides):
    with pytest.raises(BadConfig):
        PoolConfig(kind="k", **overrides)


def test_quota_limit_is_the_period_quota_knob():
    cfg = PoolConfig(kind="k", quota_limit=2)
    assert cfg.quota_limit == 2
    dumped = cfg.to_dict()
    assert dumped["quota_limit"] == 2
    assert "total_quota" not in dumped
    assert "target_quota" not in dumped
    replaced = cfg.with_overrides(quota_limit=3)
    assert replaced.quota_limit == 3


def test_acquire_request_accepts_affinity_hint():
    assert AcquireRequest(probe="site").probe == "site"
    assert AcquireRequest(affinity="c").affinity == "c"
    with pytest.raises(ValueError, match="affinity"):
        AcquireRequest(affinity="")


def test_acquire_request_normalises_tags():
    assert AcquireRequest(tags=["http", "us"]).tags == frozenset({"http", "us"})
    assert AcquireRequest(tags={"http"}).tags == frozenset({"http"})
    assert AcquireRequest(tags=("http", "us")).tags == frozenset({"http", "us"})
    with pytest.raises(TypeError, match="iterable"):
        AcquireRequest(tags="http")
    with pytest.raises(TypeError, match="iterable"):
        AcquireRequest(tags=5)
    with pytest.raises(ValueError, match="non-empty"):
        AcquireRequest(tags=["http", ""])


def test_lease_supports_replace_and_asdict_without_resource():
    lease = Lease(token="t", pool="p", rid="r")
    assert lease.resource is None
    clone = replace(lease, consumer="c")
    assert clone.consumer == "c" and clone.resource is None
    dumped = asdict(lease)
    assert dumped["rid"] == "r" and dumped["resource"] is None


# -- idempotency -----------------------------------------------------------


async def test_redis_idempotency_store_roundtrip():
    client = fakeredis.aioredis.FakeRedis()
    store = RedisIdempotencyStore(client=client, ttl=60)
    try:
        assert await store.aget("missing") is None
        await store.aput("k", {"ok": True})
        assert await store.aget("k") == {"ok": True}
    finally:
        await client.aclose()


async def test_default_coordination_shared_storage_start_warns_about_foreign_writers(
    shared_backend_harness, tmp_path, caplog
):
    client = fakeredis.aioredis.FakeRedis()
    sqlite_path = str(tmp_path / "shared-warn.sqlite3")
    first = Purser(
        maintenance_enabled=False,
        storage="sqlite",
        coordination="redis",
        sqlite_path=sqlite_path,
        redis_client=client,
    )
    second = Purser(
        maintenance_enabled=False,
        storage="sqlite",
        coordination="redis",
        sqlite_path=sqlite_path,
        redis_client=client,
    )
    (await first.register_adapter(FakeChecker()))
    (await second.register_adapter(FakeChecker()))
    await first.start()
    first_pool = (await first.create_pool("shared", "fakecheck"))
    [rid] = await seed(first_pool, n=1)
    lease = await first_pool.acquire(AcquireRequest(consumer="c"))
    try:
        with caplog.at_level(logging.WARNING, logger="purser"):
            await second.start()
            second_pool = (await second.create_pool("shared", "fakecheck"))
            await second_pool._ensure_started("test")
        messages = [record.getMessage() for record in caplog.records]
        assert any(
            "registered by another instance" in message for message in messages
        ), messages
        # The joining instance still accounts for the live slot it aligned to.
        assert (await second_pool.get(rid)).slots.used_slots == 1
        await first_pool.release(lease)
    finally:
        await first.close()
        await second.close()
        await client.aclose()


async def test_cross_instance_idempotent_acquire_replays_shared_lease(
    shared_backend_harness, tmp_path
):
    client = fakeredis.aioredis.FakeRedis()
    sqlite_path = str(tmp_path / "shared.sqlite3")
    first = Purser(
        maintenance_enabled=False,
        storage="sqlite",
        coordination="redis",
        sqlite_path=sqlite_path,
        redis_client=client,
    )
    second = Purser(
        maintenance_enabled=False,
        storage="sqlite",
        coordination="redis",
        sqlite_path=sqlite_path,
        redis_client=client,
    )
    (await first.register_adapter(FakeChecker()))
    (await second.register_adapter(FakeChecker()))
    await first.start()
    first_pool = (await first.create_pool("shared", "fakecheck"))
    rids = await seed(first_pool, n=2)
    await second.start()
    second_pool = (await second.create_pool("shared", "fakecheck"))
    # create_pool starts the pool on a background task whose startup reconcile
    # (grace=0) would otherwise race the acquire below from the other instance.
    await second_pool._ensure_started("test")
    try:
        original = await first_pool.acquire(
            AcquireRequest(consumer="c", idempotency_key="retry-1")
        )
        replayed = await second_pool.acquire(
            AcquireRequest(consumer="c", idempotency_key="retry-1")
        )
        assert replayed.token == original.token
        assert replayed.rid == original.rid
        assert replayed.resource is not None
        leases = await second_pool.leases(original.rid)
        assert [lease.token for lease in leases] == [original.token]
        resources = [await first_pool.storage.get("shared", rid) for rid in rids]
        assert sum(resource.slots.used_slots for resource in resources if resource) == 1
        await second_pool.release(replayed)
        released = await first_pool.storage.get("shared", original.rid)
        assert released is not None and released.slots.used_slots == 0
    finally:
        await first.close()
        await second.close()
        await client.aclose()


async def test_cross_instance_replayed_lease_is_heartbeaten_locally(
    shared_backend_harness, tmp_path
):
    client = fakeredis.aioredis.FakeRedis()
    sqlite_path = str(tmp_path / "shared-heartbeat.sqlite3")
    first = Purser(
        maintenance_enabled=False,
        storage="sqlite",
        coordination="redis",
        sqlite_path=sqlite_path,
        redis_client=client,
    )
    second = Purser(
        maintenance_enabled=False,
        storage="sqlite",
        coordination="redis",
        sqlite_path=sqlite_path,
        redis_client=client,
    )
    (await first.register_adapter(FakeChecker()))
    (await second.register_adapter(FakeChecker()))
    await first.start()
    first_pool = (await first.create_pool(
        "shared", "fakecheck", lease_ttl=1.0, heartbeat_interval=0.02
    ))
    [rid] = await seed(first_pool, n=1)
    await second.start()
    second_pool = (await second.create_pool(
        "shared", "fakecheck", lease_ttl=1.0, heartbeat_interval=0.02
    ))
    # Let the joining pool's startup reconcile finish before the other
    # instance starts acquiring; otherwise they race on the shared storage.
    await second_pool._ensure_started("test")
    try:
        original = await first_pool.acquire(
            AcquireRequest(consumer="c", idempotency_key="retry-heartbeat")
        )
        replayed = await second_pool.acquire(
            AcquireRequest(consumer="c", idempotency_key="retry-heartbeat")
        )
        assert replayed.token == original.token
        assert second_pool._lease.ctx.leases.get(original.token) is not None
        first_pool._lease.ctx.leases.unregister(original.token)
        # Outlast the original TTL (1.0s) with margin: the un-heartbeaten
        # lease would be gone, and only second's renewals keep it alive.
        await asyncio.sleep(1.5)
        assert await second_pool._lease.ctx.coordination.get_lease(
            "shared", original.token
        ) is not None
        resource = await second_pool.storage.get("shared", rid)
        assert resource is not None and resource.slots.used_slots == 1
        await second_pool.release(replayed)
    finally:
        await first.close()
        await second.close()
        await client.aclose()


async def test_cross_instance_revoke_invalidates_local_idempotency_replay(
    shared_backend_harness, tmp_path
):
    client = fakeredis.aioredis.FakeRedis()
    sqlite_path = str(tmp_path / "shared-revoke.sqlite3")
    first = Purser(
        maintenance_enabled=False,
        storage="sqlite",
        coordination="redis",
        sqlite_path=sqlite_path,
        redis_client=client,
    )
    second = Purser(
        maintenance_enabled=False,
        storage="sqlite",
        coordination="redis",
        sqlite_path=sqlite_path,
        redis_client=client,
    )
    (await first.register_adapter(FakeChecker()))
    (await second.register_adapter(FakeChecker()))
    await first.start()
    first_pool = (await first.create_pool("shared", "fakecheck"))
    await seed(first_pool, n=2)
    await second.start()
    second_pool = (await second.create_pool("shared", "fakecheck"))
    # Wait out the joining pool's startup reconcile before acquiring on first.
    await second_pool._ensure_started("test")
    try:
        original = await first_pool.acquire(
            AcquireRequest(consumer="c", idempotency_key="retry-revoked")
        )
        await second_pool.admin.force_revoke(
            original.rid, operator="test", reason="foreign revoke"
        )
        replacement = await first_pool.acquire(AcquireRequest(consumer="c2"))
        replayed = await first_pool.acquire(
            AcquireRequest(
                consumer="c",
                idempotency_key="retry-revoked",
                timeout=0.5,
                ignore_cooldown=True,
            )
        )
        assert replayed.token != original.token
        assert replayed.token != replacement.token
        assert await second_pool._lease.ctx.coordination.get_lease(
            "shared", original.token
        ) is None
        await first_pool.release(replayed)
        await first_pool.release(replacement)
    finally:
        await first.close()
        await second.close()
        await client.aclose()


async def test_concurrent_cross_instance_idempotency_does_not_double_acquire(
    shared_backend_harness, tmp_path, monkeypatch
):
    client = fakeredis.aioredis.FakeRedis()
    sqlite_path = str(tmp_path / "shared.sqlite3")
    first = Purser(
        maintenance_enabled=False,
        storage="sqlite",
        coordination="redis",
        sqlite_path=sqlite_path,
        redis_client=client,
    )
    second = Purser(
        maintenance_enabled=False,
        storage="sqlite",
        coordination="redis",
        sqlite_path=sqlite_path,
        redis_client=client,
    )
    (await first.register_adapter(FakeChecker()))
    (await second.register_adapter(FakeChecker()))
    await first.start()
    first_pool = (await first.create_pool("shared", "fakecheck"))
    rids = await seed(first_pool, n=2)
    await second.start()
    second_pool = (await second.create_pool("shared", "fakecheck"))
    # The paused acquire on first must not overlap second's startup reconcile.
    await second_pool._ensure_started("test")
    try:
        request = AcquireRequest(consumer="c", idempotency_key="retry-race")
        claimed = asyncio.Event()
        proceed = asyncio.Event()
        real_acquire = first_pool._lease._acquire_request

        async def paused_acquire(acquire_request):
            claimed.set()
            await proceed.wait()
            return await real_acquire(acquire_request)

        monkeypatch.setattr(first_pool._lease, "_acquire_request", paused_acquire)
        first_acquire = asyncio.create_task(first_pool.acquire(request))
        await asyncio.wait_for(claimed.wait(), 1.0)
        with pytest.raises(BadConfig, match="already being processed"):
            await second_pool.acquire(request)
        proceed.set()
        acquired = await asyncio.wait_for(first_acquire, 1.0)
        resources = [await first_pool.storage.get("shared", rid) for rid in rids]
        assert sum(resource.slots.used_slots for resource in resources if resource) == 1
        await first_pool.release(acquired)
    finally:
        await first.close()
        await second.close()
        await client.aclose()


async def test_idempotency_cache_write_failure_releases_acquired_lease(
    make_pool, monkeypatch
):
    pool = (await make_pool(max_slots=1))
    [rid] = await seed(pool, n=1)

    async def fail_put(self, key, result):
        raise RuntimeError("cache unavailable")

    monkeypatch.setattr(type(pool._lease.ctx.purser.idempotency), "aput", fail_put)
    with pytest.raises(RuntimeError, match="cache unavailable"):
        await pool.acquire(AcquireRequest(consumer="c", idempotency_key="cache-fail"))

    resource = await pool.get(rid)
    assert resource is not None and resource.slots.used_slots == 0
    assert await pool._lease.ctx.coordination.active(pool.name) == []


async def test_idempotency_cache_write_cancellation_releases_acquired_lease(
    make_pool, monkeypatch
):
    pool = (await make_pool(max_slots=1))
    [rid] = await seed(pool, n=1)
    entered = asyncio.Event()

    async def block_put(self, key, result):
        entered.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(type(pool._lease.ctx.purser.idempotency), "aput", block_put)
    acquiring = asyncio.create_task(
        pool.acquire(AcquireRequest(consumer="c", idempotency_key="cache-cancel"))
    )
    await asyncio.wait_for(entered.wait(), 1.0)
    acquiring.cancel()
    with pytest.raises(asyncio.CancelledError):
        await acquiring

    resource = await pool.get(rid)
    assert resource is not None and resource.slots.used_slots == 0
    assert await pool.acquire(AcquireRequest(consumer="c2", timeout=0.2))


async def test_idempotency_cache_write_failure_completes_inflight_waiters(
    make_pool, monkeypatch
):
    pool = (await make_pool(max_slots=1))
    [rid] = await seed(pool, n=1)
    entered = asyncio.Event()
    proceed = asyncio.Event()

    async def blocked_put(self, key, result):
        entered.set()
        await proceed.wait()
        raise RuntimeError("cache unavailable")

    monkeypatch.setattr(type(pool._lease.ctx.purser.idempotency), "aput", blocked_put)
    request = AcquireRequest(consumer="c", idempotency_key="cache-waiters")
    first = asyncio.create_task(pool.acquire(request))
    await asyncio.wait_for(entered.wait(), 1.0)
    second = asyncio.create_task(pool.acquire(request))
    await asyncio.sleep(0)
    proceed.set()
    results = await asyncio.wait_for(
        asyncio.gather(first, second, return_exceptions=True), 1.0
    )
    assert all(isinstance(result, RuntimeError) for result in results)
    resource = await pool.get(rid)
    assert resource is not None and resource.slots.used_slots == 0


async def test_idempotency_claim_survives_slow_acquire(
    shared_backend_harness, tmp_path, monkeypatch
):
    client = fakeredis.aioredis.FakeRedis()
    first = Purser(
        maintenance_enabled=False,
        coordination="redis",
        redis_client=client,
    )
    second = Purser(
        maintenance_enabled=False,
        coordination="redis",
        redis_client=client,
    )
    for ps in (first, second):
        await ps.register_adapter(FakeChecker())
        await ps.start()
    first_pool = (await first.create_pool("shared", "fakecheck"))
    second_pool = (await second.create_pool("shared", "fakecheck"))
    await seed(first_pool, n=1)
    first.idempotency.ttl = 1.1
    entered = asyncio.Event()
    proceed = asyncio.Event()
    real_acquire = first_pool._lease._acquire_request

    async def paused_acquire(request):
        entered.set()
        await proceed.wait()
        return await real_acquire(request)

    monkeypatch.setattr(first_pool._lease, "_acquire_request", paused_acquire)
    try:
        request = AcquireRequest(consumer="c", idempotency_key="slow-claim")
        acquiring = asyncio.create_task(first_pool.acquire(request))
        await asyncio.wait_for(entered.wait(), 1.0)
        await asyncio.sleep(1.35)
        with pytest.raises(BadConfig, match="already being processed"):
            await second_pool.acquire(request)
        proceed.set()
        lease = await asyncio.wait_for(acquiring, 1.0)
        await first_pool.release(lease)
    finally:
        await first.close()
        await second.close()
        await client.aclose()


async def test_idempotency_claim_cancellation_after_commit_is_released(
    shared_backend_harness, monkeypatch
):
    client = fakeredis.aioredis.FakeRedis()
    ps = Purser(
        maintenance_enabled=False,
        coordination="redis",
        redis_client=client,
    )
    (await ps.register_adapter(FakeChecker()))
    await ps.start()
    pool = (await ps.create_pool("p", "fakecheck"))
    await seed(pool, n=1)
    committed = asyncio.Event()
    proceed = asyncio.Event()
    real_set = client.set

    async def delayed_set(*args, **kwargs):
        result = await real_set(*args, **kwargs)
        committed.set()
        await proceed.wait()
        return result

    monkeypatch.setattr(client, "set", delayed_set)
    try:
        acquiring = asyncio.create_task(
            pool.acquire(AcquireRequest(consumer="c", idempotency_key="cancel-claim"))
        )
        await asyncio.wait_for(committed.wait(), 1.0)
        acquiring.cancel()
        await asyncio.sleep(0)
        proceed.set()
        with pytest.raises(asyncio.CancelledError):
            await acquiring
        lease = await pool.acquire(
            AcquireRequest(consumer="c", idempotency_key="cancel-claim", timeout=0.5)
        )
        await pool.release(lease)
    finally:
        await ps.close()
        await client.aclose()


async def test_purser_uses_redis_idempotency_when_configured():
    client = fakeredis.aioredis.FakeRedis()
    ps = Purser(maintenance_enabled=False, redis_client=client)
    try:
        assert isinstance(ps.idempotency, RedisIdempotencyStore)
        await ps.idempotency.aput("k", {"n": 1})
        assert await ps.idempotency.aget("k") == {"n": 1}
    finally:
        await ps.close()
        await client.aclose()


async def test_purser_closes_owned_redis_idempotency_client(monkeypatch):
    client = fakeredis.aioredis.FakeRedis()
    closed = False
    original_close = client.aclose

    async def tracked_close():
        nonlocal closed
        closed = True
        await original_close()

    monkeypatch.setattr(client, "aclose", tracked_close)
    monkeypatch.setattr("redis.asyncio.from_url", lambda *args, **kwargs: client)
    ps = Purser(maintenance_enabled=False, redis_url="redis://fake")
    await ps.idempotency.aput("k", {"n": 1})
    await ps.close()
    assert closed


async def test_purser_does_not_close_injected_redis_client(monkeypatch):
    client = fakeredis.aioredis.FakeRedis()
    closed = False
    original_close = client.aclose

    async def tracked_close():
        nonlocal closed
        closed = True
        await original_close()

    monkeypatch.setattr(client, "aclose", tracked_close)
    ps = Purser(maintenance_enabled=False, redis_client=client)
    await ps.idempotency.aput("k", {"n": 1})
    await ps.close()
    assert not closed
    await client.aclose()


def test_all_exceptions_are_exported_from_top_level():
    import purser
    import purser.errors as errors

    for name, value in vars(errors).items():
        if isinstance(value, type) and issubclass(value, errors.PurserError):
            assert getattr(purser, name) is value, name


async def test_build_purser_reads_service_env(monkeypatch, tmp_path):
    from purser.ui.server import build_purser

    monkeypatch.setenv("PURSER_STORAGE", "sqlite")
    monkeypatch.setenv("PURSER_SQLITE_PATH", str(tmp_path / "svc.db"))
    monkeypatch.setenv("PURSER_COORDINATION", "memory")
    monkeypatch.setenv("PURSER_AUDIT_PATH", str(tmp_path / "audit.db"))
    monkeypatch.delenv("PURSER_REDIS_URL", raising=False)
    monkeypatch.delenv("PURSER_MYSQL_URL", raising=False)

    ps = build_purser()
    try:
        assert ps.storage_kind == "sqlite"
        assert ps.coordination_kind == "memory"
        assert ps.sqlite_path == str(tmp_path / "svc.db")
        assert ps.audit_path == str(tmp_path / "audit.db")
    finally:
        await ps.close()

    override = build_purser(storage="memory")
    try:
        assert override.storage_kind == "memory"
    finally:
        await override.close()


def test_report_views_are_exported_from_types_namespace():
    import purser.types as types
    from purser.core import views

    for name in (
        "PoolStats",
        "UsageReport",
        "UsageWindow",
        "UsageTotals",
        "UsageGroup",
        "ActiveUsage",
        "ActiveUsageGroup",
        "PoolUsage",
        "ValidateJobView",
        "ValidateJobCancelView",
        "ValidateJobError",
    ):
        assert getattr(types, name) is getattr(views, name)
        assert name in types.__all__

    assert views.PoolStats.__required_keys__ >= {"name", "counts", "config"}
    assert views.UsageReport.__required_keys__ >= {
        "window",
        "totals",
        "groups",
        "active",
        "pools",
    }
    assert views.ValidateJobView.__required_keys__ >= {
        "id",
        "status",
        "pending",
        "errors",
    }
    assert "cancelled" in views.ValidateJobCancelView.__required_keys__
