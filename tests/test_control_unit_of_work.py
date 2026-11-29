from __future__ import annotations

import asyncio
import json
import os
import uuid
from typing import Any

import pytest

from purser.backends.mysql import MySqlStorage
from purser.backends.sqlite import SqliteStorage
from purser.control.contracts import HoldingStatus, OperationKind
from purser.control.unit_of_work import MySqlUnitOfWork, SqliteUnitOfWork
from purser.core.resource import Resource, Slots
from purser.core.state import ResourceState
from purser.crypto import SecretCodec
from purser.errors import ConfigError, IntentConflict

MYSQL_URL = os.environ.get("PURSER_TEST_MYSQL_URL")
BACKENDS = ["sqlite", "mysql"] if MYSQL_URL else ["sqlite"]


@pytest.fixture(params=BACKENDS)
async def backend(request, tmp_path):
    if request.param == "sqlite":
        storage = SqliteStorage(
            path=str(tmp_path / "control.db"), codec=SecretCodec(b"k" * 32)
        )
        yield storage, SqliteUnitOfWork(storage), "sqlite"
        await storage.close()
    else:
        storage = MySqlStorage(url=MYSQL_URL)
        await storage._ensure_conn()
        try:
            yield storage, MySqlUnitOfWork(storage), "mysql"
        finally:
            await storage.close()


@pytest.fixture
def pool() -> str:
    return f"uow-{uuid.uuid4().hex}"


def _resource(
    rid: str,
    *,
    max_slots: int = 1,
    mutex_group: str | None = None,
    state: ResourceState = ResourceState.IDLE,
) -> Resource:
    return Resource(
        id=rid,
        kind="test",
        payload={"nested": {"value": rid}, "port": 8080},
        state=state,
        slots=Slots(max_slots=max_slots),
        tags=frozenset({"test"}),
        mutex_group=mutex_group,
        meta={"created_at": 10.0, "custom": "kept"},
    )


async def _intent(
    uow,
    pool: str,
    key: str,
    *,
    operation: OperationKind = "acquire",
    owner: str = "owner",
    now: float = 100.0,
    lease_until: float = 1_000.0,
    request_hash: str | None = None,
):
    return await uow.ensure_intent(
        pool,
        operation,
        key,
        request_hash or f"hash-{key}",
        json.dumps({"key": key}),
        owner,
        now,
        lease_until,
    )


async def _acquire(
    uow,
    pool: str,
    rid: str,
    token: str,
    *,
    consumer: str | None = "consumer",
    slots: int = 1,
    expected_version: int = 1,
    consumer_limit: int | None = None,
    affinity_key: str | None = "affinity",
    allow_duplicate: bool = False,
    now: float = 110.0,
    owner_id: str | None = "owner",
    owner_generation: int | None = 1,
):
    intent = await _intent(uow, pool, token)
    claimed = await uow.claim_intent(intent["id"], "owner", 101.0, 1_000.0)
    assert claimed is not None
    result = await uow.commit_acquire(
        intent["id"],
        token=token,
        rid=rid,
        consumer=consumer,
        slots=slots,
        started_at=100.0,
        expires_at=500.0,
        heartbeat_at=101.0,
        priority=3,
        use_limit=10,
        target="target-a",
        trace_id=f"trace-{token}",
        affinity_key=affinity_key,
        consumer_limit=consumer_limit,
        allow_duplicate=allow_duplicate,
        expected_version=expected_version,
        now=now,
        owner_id=owner_id,
        owner_generation=owner_generation,
    )
    return intent, result


async def test_stale_acquire_owner_cannot_commit(backend, pool):
    storage, uow, _ = backend
    await storage.put(pool, _resource("r"))
    _, stale = await _acquire(uow, pool, "r", "stale", owner_generation=0)
    assert not stale["ok"] and stale["reason"] == "stale_owner"
    assert await _count(storage, "consumer_holdings", pool) == 0
    resource = await storage.get(pool, "r")
    assert resource is not None and resource.slots.used_slots == 0

    intent, committed = await _acquire(uow, pool, "r", "current")
    assert committed["ok"]
    assert await uow.activate_holding(pool, "current", intent["id"], 1, 120.0)
    assert await uow.activate_holding(pool, "current", intent["id"], 1, 121.0)
    assert not await uow.activate_holding(
        pool, "current", intent["id"], 0, 122.0
    )


async def _release_intent(
    uow,
    pool: str,
    token: str,
    status: HoldingStatus,
    *,
    suffix: str = "",
):
    operation: OperationKind = {
        "released": "release",
        "revoked": "revoke",
        "expired": "expire",
    }[status]
    intent = await uow.ensure_intent(
        pool,
        operation,
        f"{status}:{token}{suffix}",
        f"hash-{status}:{token}{suffix}",
        json.dumps({"token": token}),
        "owner",
        100.0,
        1_000.0,
    )
    claimed = await uow.claim_intent(intent["id"], "owner", 101.0, 1_000.0)
    assert claimed is not None
    return claimed


async def _execute(storage, sql: str, params: tuple[Any, ...] = ()) -> None:
    if isinstance(storage, SqliteStorage):
        storage._conn.execute(sql.replace("%s", "?"), params)
        storage._conn.commit()
    else:
        async with storage._conn.cursor() as cur:
            await cur.execute(sql, params)


async def _fetchone(storage, sql: str, params: tuple[Any, ...] = ()) -> Any:
    if isinstance(storage, SqliteStorage):
        row = storage._conn.execute(sql.replace("%s", "?"), params).fetchone()
        return dict(row) if row is not None else None
    async with storage._conn.cursor(storage._dict_cursor()) as cur:
        await cur.execute(sql, params)
        return await cur.fetchone()


async def _count(storage, table: str, pool: str) -> int:
    row = await _fetchone(
        storage, f"SELECT COUNT(*) AS n FROM {table} WHERE pool = %s", (pool,)
    )
    return int(row["n"])


async def test_reconciler_repairs_slots_counters_and_mutex(backend, pool):
    storage, uow, _ = backend
    await storage.put(pool, _resource("r", mutex_group="group"))
    _, acquired = await _acquire(uow, pool, "r", "token")
    assert acquired["ok"]
    await _execute(
        storage,
        "UPDATE resources SET used_slots = 0, state = 'idle' WHERE pool = %s AND id = %s",
        (pool, "r"),
    )
    await _execute(
        storage,
        "UPDATE consumer_counters SET active_count = 99 WHERE pool = %s",
        (pool,),
    )
    await _execute(storage, "DELETE FROM mutex_holdings WHERE pool = %s", (pool,))

    assert await uow.repair_accounting(pool) == 1
    resource = await storage.get(pool, "r")
    assert resource is not None and resource.slots.used_slots == 1
    assert resource.state is ResourceState.FULL
    counter = await _fetchone(
        storage, "SELECT active_count FROM consumer_counters WHERE pool = %s", (pool,)
    )
    assert counter["active_count"] == 1
    assert await _count(storage, "mutex_holdings", pool) == 1
    assert await uow.repair_accounting(pool) == 0


async def test_legacy_lease_backfill_is_exact_and_releasable(backend, pool):
    storage, uow, _ = backend
    resource = _resource("legacy", mutex_group="group")
    await storage.put(pool, resource)
    assert (await storage.transition_acquire(pool, "legacy", 1)).ok
    await _execute(
        storage,
        "INSERT INTO pool_bindings (pool, storage_kind, coordination_kind, "
        "coordination_id, claim_token, updated_at, protocol_version) "
        "VALUES (%s, %s, 'redis', 'redis', 'claim', 1.0, 1)",
        (pool, "sqlite" if isinstance(storage, SqliteStorage) else "mysql"),
    )
    lease = {
        "pool": pool,
        "rid": "legacy",
        "token": "legacy-token",
        "consumer": "alice",
        "slots": 1,
        "started_at": 10.0,
        "expires_at": 500.0,
        "heartbeat_at": 11.0,
        "priority": 2,
        "use_limit": 3,
        "used": 1,
        "target": "target-a",
        "trace_id": "legacy-trace",
        "outcome": "ok",
    }
    with pytest.raises(ConfigError, match="do not match"):
        await uow.enable_control_plane(pool, legacy_leases=[])
    assert await _count(storage, "consumer_holdings", pool) == 0
    binding = await _fetchone(
        storage, "SELECT protocol_version FROM pool_bindings WHERE pool = %s", (pool,)
    )
    assert binding["protocol_version"] == 1

    assert await uow.enable_control_plane(pool, legacy_leases=[lease]) == 2
    holding = await uow.get_holding(pool, "legacy-token")
    assert holding is not None and holding["status"] == "active"
    assert holding["resource_fence"] == 0
    counter = await _fetchone(
        storage,
        "SELECT active_count FROM consumer_counters WHERE pool = %s AND consumer = %s",
        (pool, "alice"),
    )
    assert counter["active_count"] == 1
    assert await _count(storage, "mutex_holdings", pool) == 1
    release = await _release_intent(uow, pool, "legacy-token", "released")
    result = await uow.commit_release(
        pool,
        "legacy-token",
        status="released",
        outcome="ok",
        used=2,
        released_at=120.0,
        intent_id=release["id"],
        owner_id="owner",
        owner_generation=1,
        kind="test",
        now=120.0,
    )
    assert result["ok"]
    stored = await storage.get(pool, "legacy")
    assert stored is not None and stored.slots.used_slots == 0


async def test_intent_replay_conflict_claim_and_abort(backend, pool):
    storage, uow, _ = backend
    first = await _intent(uow, pool, "same")
    replay = await _intent(uow, pool, "same", owner="other", now=200.0)
    assert replay == first
    with pytest.raises(IntentConflict):
        await _intent(uow, pool, "same", request_hash="different")

    assert await uow.get_intent("missing") is None
    assert await uow.claim_intent(first["id"], "other", 101.0, 900.0) is None
    same_owner = await uow.claim_intent(first["id"], "owner", 102.0, 900.0)
    assert same_owner is not None
    assert same_owner["owner_generation"] == 1
    assert same_owner["attempts"] == 1
    takeover = await uow.claim_intent(first["id"], "other", 900.0, 1_200.0)
    assert takeover is not None
    assert takeover["owner_generation"] == 2
    assert takeover["attempts"] == 2
    assert takeover["owner_id"] == "other"

    assert not await uow.set_intent_status(
        first["id"], "failed", "owner", 1, finished=True, now=901.0
    )
    assert await uow.set_intent_status(
        first["id"],
        "failed",
        "other",
        2,
        result_json='{"done": true}',
        error="injected",
        finished=True,
        now=902.0,
    )
    failed = await uow.get_intent(first["id"])
    assert failed is not None
    assert failed["finished_at"] == 902.0
    assert failed["result_json"] == '{"done": true}'
    assert failed["error"] == "injected"
    assert await uow.claim_intent(first["id"], "other", 903.0, 1_300.0) is None

    abortable = await _intent(uow, pool, "abort")
    assert not await uow.abort_intent(
        abortable["id"], "owner", 99, 103.0
    )
    assert await uow.abort_intent(abortable["id"], "owner", 0, 103.0)
    assert not await uow.abort_intent(abortable["id"], "owner", 0, 104.0)
    aborted = await uow.get_intent(abortable["id"])
    assert aborted is not None and aborted["status"] == "aborted"
    assert await _count(storage, "operation_intents", pool) == 2


async def test_concurrent_ensure_intent_is_unique(backend, pool):
    storage, uow, _ = backend
    views = await asyncio.gather(
        *(_intent(uow, pool, "race") for _ in range(8))
    )
    assert len({view["id"] for view in views}) == 1
    assert await _count(storage, "operation_intents", pool) == 1


async def test_consumer_cap_mutex_and_resource_version_cas(backend, pool):
    storage, uow, _ = backend
    await storage.put(pool, _resource("r1", max_slots=2, mutex_group="group"))
    await storage.put(pool, _resource("r2", max_slots=2, mutex_group="group"))
    await storage.put(pool, _resource("shared", max_slots=3))
    await storage.put(pool, _resource("full", max_slots=2))

    _, first = await _acquire(uow, pool, "r1", "t1", consumer_limit=1)
    assert first["ok"] and first["reason"] == "committed"
    counter = await _fetchone(
        storage,
        "SELECT * FROM consumer_counters WHERE pool = %s AND consumer = %s",
        (pool, "consumer"),
    )
    assert counter["active_count"] == 1

    _, capped = await _acquire(uow, pool, "r2", "t2", consumer_limit=1)
    assert not capped["ok"] and capped["reason"] == "consumer_limit"
    _, mutexed = await _acquire(
        uow, pool, "r2", "t3", consumer="consumer", consumer_limit=2
    )
    assert not mutexed["ok"] and mutexed["reason"] == "mutex_conflict"
    assert await _count(storage, "consumer_holdings", pool) == 1
    assert await _count(storage, "pool_events", pool) == 1

    _, full = await _acquire(uow, pool, "full", "full-1", consumer="first")
    _, exhausted = await _acquire(
        uow,
        pool,
        "full",
        "full-2",
        consumer="second",
        slots=2,
        expected_version=2,
    )
    assert full["ok"]
    assert not exhausted["ok"] and exhausted["reason"] == "slots_unavailable"
    full_resource = await storage.get(pool, "full")
    assert full_resource is not None
    assert full_resource.slots.used_slots == 1 and full_resource.version == 2

    i1 = await _intent(uow, pool, "cas-1")
    i2 = await _intent(uow, pool, "cas-2")
    results = await asyncio.gather(
        uow.commit_acquire(
            i1["id"],
            token="cas-t1",
            rid="shared",
            consumer=None,
            slots=1,
            started_at=100.0,
            expires_at=500.0,
            heartbeat_at=100.0,
            priority=0,
            use_limit=None,
            target=None,
            trace_id=None,
            affinity_key=None,
            consumer_limit=None,
            expected_version=1,
            now=120.0,
        ),
        uow.commit_acquire(
            i2["id"],
            token="cas-t2",
            rid="shared",
            consumer=None,
            slots=1,
            started_at=100.0,
            expires_at=500.0,
            heartbeat_at=100.0,
            priority=0,
            use_limit=None,
            target=None,
            trace_id=None,
            affinity_key=None,
            consumer_limit=None,
            expected_version=1,
            now=120.0,
        ),
    )
    assert sorted(result["ok"] for result in results) == [False, True]
    loser = next(result for result in results if not result["ok"])
    assert loser["reason"] == "version_conflict"
    stored = await storage.get(pool, "shared")
    assert stored is not None
    assert stored.slots.used_slots == 1
    assert stored.version == 2


async def test_acquire_fence_full_resource_idempotency_and_abort(backend, pool):
    storage, uow, _ = backend
    await storage.put(pool, _resource("r", max_slots=2, mutex_group="group"))
    intent, result = await _acquire(uow, pool, "r", "token", consumer_limit=2)
    assert result["ok"]
    resource = result["resource"]
    assert isinstance(resource, Resource)
    assert resource.payload == {"nested": {"value": "r"}, "port": 8080}
    assert resource.meta["custom"] == "kept"
    assert resource.slots.used_slots == 1
    assert resource.state is ResourceState.ACTIVE
    assert resource.version == 2
    assert result["holding"]["status"] == "prepared"
    assert result["holding"]["resource_fence"] == 1
    assert result["holding"]["owner_generation"] == 1
    assert result["event"]["aggregate_version"] == 2
    assert isinstance(json.loads(result["event"]["data"]), dict)

    row = await _fetchone(
        storage,
        "SELECT * FROM resources WHERE pool = %s AND id = %s",
        (pool, "r"),
    )
    assert row["allocation_seq"] == 1
    committed = await uow.get_intent(intent["id"])
    assert committed is not None
    assert committed["status"] == "db_committed"
    assert committed["fence"] == 1
    assert committed["expected_version"] == 1
    affinity = await _fetchone(
        storage,
        "SELECT * FROM affinity_stats WHERE pool = %s AND affinity_key = %s",
        (pool, "affinity"),
    )
    assert affinity["score"] == 1
    assert affinity["version"] == 1
    mutex = await _fetchone(
        storage,
        "SELECT * FROM mutex_holdings WHERE pool = %s AND token = %s",
        (pool, "token"),
    )
    assert mutex["fence"] == 1

    replay = await uow.commit_acquire(
        intent["id"],
        token="token",
        rid="r",
        consumer="consumer",
        slots=1,
        started_at=100.0,
        expires_at=500.0,
        heartbeat_at=101.0,
        priority=3,
        use_limit=10,
        target="target-a",
        trace_id="trace-token",
        affinity_key="affinity",
        consumer_limit=2,
        expected_version=1,
        now=111.0,
    )
    assert replay["ok"] and replay["reason"] == "already_committed"
    assert replay["event"] is None
    wrong_resource = await uow.commit_acquire(
        intent["id"],
        token="token",
        rid="wrong",
        consumer="consumer",
        slots=1,
        started_at=100.0,
        expires_at=500.0,
        heartbeat_at=101.0,
        priority=3,
        use_limit=10,
        target="target-a",
        trace_id="trace-token",
        affinity_key="affinity",
        consumer_limit=2,
        expected_version=1,
        now=111.0,
    )
    assert not wrong_resource["ok"] and wrong_resource["reason"] == "token_conflict"
    assert await _count(storage, "pool_events", pool) == 1
    counter = await _fetchone(
        storage,
        "SELECT * FROM consumer_counters WHERE pool = %s AND consumer = %s",
        (pool, "consumer"),
    )
    assert counter["active_count"] == 1
    assert not await uow.abort_intent(intent["id"], "owner", 1, 112.0)


async def test_shared_affinity_read_and_duplicate_admission(backend, pool):
    storage, uow, _ = backend
    await storage.put(pool, _resource("shared", max_slots=3))
    await storage.put(pool, _resource("other"))

    _, first = await _acquire(uow, pool, "shared", "first", affinity_key="shared-key")
    assert first["ok"]
    _, duplicate = await _acquire(
        uow,
        pool,
        "shared",
        "duplicate",
        affinity_key="shared-key",
        expected_version=2,
    )
    assert not duplicate["ok"] and duplicate["reason"] == "duplicate_hold"
    _, allowed = await _acquire(
        uow,
        pool,
        "shared",
        "allowed",
        affinity_key="shared-key",
        allow_duplicate=True,
        expected_version=2,
    )
    assert allowed["ok"]
    stats = await uow.list_affinity_stats(pool, "shared-key")
    assert [(row["rid"], row["score"]) for row in stats] == [("shared", 2.0)]
    assert await uow.list_affinity_stats(pool, "missing") == []


async def test_fence_and_late_release_are_safe_for_shared_resource(backend, pool):
    storage, uow, _ = backend
    await storage.put(pool, _resource("shared", max_slots=2))
    first_intent, first = await _acquire(uow, pool, "shared", "old")
    second_intent, second = await _acquire(
        uow, pool, "shared", "new", consumer="other", expected_version=2
    )
    assert first["holding"]["resource_fence"] == 1
    assert second["holding"]["resource_fence"] == 2
    assert await uow.activate_holding(
        pool, "old", first_intent["id"], 1, 130.0
    )
    assert await uow.activate_holding(
        pool, "new", second_intent["id"], 1, 130.0
    )
    assert await uow.renew_holding(
        pool,
        "old",
        expires_at=800.0,
        heartbeat_at=140.0,
        used=2,
        owner_generation=1,
        now=140.0,
    )

    release_intent = await _release_intent(uow, pool, "old", "released")
    terminal_intent = await _release_intent(uow, pool, "old", "expired")
    released = await uow.commit_release(
        pool,
        "old",
        status="released",
        outcome="ok",
        used=3,
        released_at=900.0,
        intent_id=release_intent["id"],
        owner_id="owner",
        owner_generation=1,
        kind="release",
        now=901.0,
    )
    assert released["ok"] and released["reason"] == "released"
    assert released["resource"].slots.used_slots == 1
    terminal = await uow.commit_release(
        pool,
        "old",
        status="expired",
        outcome="ignored",
        used=3,
        released_at=901.0,
        intent_id=terminal_intent["id"],
        owner_id="owner",
        owner_generation=1,
        kind="expire",
        now=902.0,
    )
    assert terminal["ok"] and terminal["already_terminal"]
    assert terminal["holding"]["status"] == "released"
    assert terminal["event"] is None
    terminal_status = await uow.get_intent(terminal_intent["id"])
    assert terminal_status is not None and terminal_status["status"] == "succeeded"
    assert await _count(storage, "usage_facts", pool) == 1
    assert await _count(storage, "pool_events", pool) == 3

    second_release_intent = await _release_intent(uow, pool, "new", "released")
    second_release = await uow.commit_release(
        pool,
        "new",
        status="released",
        outcome="ok",
        used=1,
        released_at=910.0,
        intent_id=second_release_intent["id"],
        owner_id="owner",
        owner_generation=1,
        kind="release",
        now=910.0,
    )
    assert second_release["resource"].slots.used_slots == 0
    assert second_release["resource"].state is ResourceState.IDLE


async def test_stale_fence_release_does_not_return_new_allocation_slots(backend, pool):
    storage, uow, _ = backend
    await storage.put(pool, _resource("r"))
    intent, acquired = await _acquire(uow, pool, "r", "stale")
    assert acquired["ok"]
    assert await uow.activate_holding(pool, "stale", intent["id"], 1, 120.0)
    await _execute(
        storage,
        "UPDATE consumer_holdings SET resource_fence = 99 WHERE pool = %s "
        "AND token = %s",
        (pool, "stale"),
    )
    release_intent = await _release_intent(uow, pool, "stale", "expired")
    result = await uow.commit_release(
        pool,
        "stale",
        status="expired",
        outcome="late",
        used=1,
        released_at=600.0,
        intent_id=release_intent["id"],
        owner_id="owner",
        owner_generation=1,
        kind="expire",
        now=600.0,
    )
    assert result["ok"] and result["reason"] == "stale_fence"
    assert result["resource"].slots.used_slots == 1
    assert result["holding"]["status"] == "expired"
    assert json.loads(result["event"]["data"])["resource_returned"] is False
    counter = await _fetchone(
        storage,
        "SELECT * FROM consumer_counters WHERE pool = %s AND consumer = %s",
        (pool, "consumer"),
    )
    assert counter["active_count"] == 0


async def test_renew_monotonic_and_release_guards_usage_facts(backend, pool):
    storage, uow, _ = backend
    await storage.put(pool, _resource("r", mutex_group="group"))
    intent, acquired = await _acquire(uow, pool, "r", "token")
    assert acquired["ok"]
    assert not await uow.renew_holding(
        pool,
        "token",
        expires_at=600.0,
        heartbeat_at=120.0,
        used=1,
        owner_generation=1,
        now=120.0,
    )
    assert await uow.activate_holding(pool, "token", intent["id"], 1, 121.0)
    assert not await uow.renew_holding(
        pool,
        "token",
        expires_at=600.0,
        heartbeat_at=122.0,
        used=1,
        owner_generation=99,
        now=122.0,
    )
    assert not await uow.renew_holding(
        pool,
        "token",
        expires_at=499.0,
        heartbeat_at=122.0,
        used=1,
        owner_generation=1,
        now=122.0,
    )
    assert await uow.renew_holding(
        pool,
        "token",
        expires_at=700.0,
        heartbeat_at=123.0,
        used=4,
        owner_generation=1,
        now=123.0,
    )
    holding = await uow.get_holding(pool, "token")
    assert holding is not None
    assert holding["used"] == 4 and holding["expires_at"] == 700.0
    assert not await uow.renew_holding(
        pool,
        "token",
        expires_at=800.0,
        heartbeat_at=124.0,
        used=3,
        owner_generation=1,
        now=124.0,
    )
    regression_intent = await _release_intent(uow, pool, "token", "released")
    regression = await uow.commit_release(
        pool,
        "token",
        status="released",
        outcome="ok",
        used=3,
        released_at=750.0,
        intent_id=regression_intent["id"],
        owner_id="owner",
        owner_generation=1,
        kind="release",
        now=750.0,
    )
    assert not regression["ok"] and regression["reason"] == "used_regression"

    await _execute(
        storage,
        "UPDATE consumer_holdings SET status = 'releasing' WHERE pool = %s "
        "AND token = %s",
        (pool, "token"),
    )
    revoke_intent = await _release_intent(uow, pool, "token", "revoked")
    released = await uow.commit_release(
        pool,
        "token",
        status="revoked",
        outcome="preempted",
        used=5,
        released_at=750.0,
        intent_id=revoke_intent["id"],
        owner_id="owner",
        owner_generation=1,
        kind="revoke",
        now=751.0,
    )
    assert released["ok"] and not released["already_terminal"]
    assert released["holding"]["outcome"] == "preempted"
    assert released["resource"].slots.used_slots == 0
    fact = await _fetchone(
        storage,
        "SELECT * FROM usage_facts WHERE pool = %s AND token = %s",
        (pool, "token"),
    )
    assert fact["kind"] == "revoke"
    assert fact["outcome"] == "preempted"
    assert fact["used"] == 5
    assert fact["duration_ms"] == 650_000
    assert await _fetchone(
        storage,
        "SELECT * FROM mutex_holdings WHERE pool = %s AND token = %s",
        (pool, "token"),
    ) is None
    finished = await uow.get_intent(revoke_intent["id"])
    assert finished is not None and finished["status"] == "succeeded"
    assert finished["finished_at"] == 751.0
    assert not await uow.renew_holding(
        pool,
        "token",
        expires_at=900.0,
        heartbeat_at=752.0,
        used=6,
        owner_generation=1,
        now=752.0,
    )


async def test_pending_holdings_and_event_cursor_filters(backend, pool):
    storage, uow, _ = backend
    other_pool = f"{pool}-other"
    await storage.put(pool, _resource("r", max_slots=2))
    await storage.put(other_pool, _resource("r"))
    pending = await _intent(uow, pool, "pending")
    aborted = await _intent(uow, pool, "aborted")
    await uow.abort_intent(aborted["id"], "owner", 0, 105.0)
    await _intent(uow, other_pool, "other")
    intent, acquired = await _acquire(uow, pool, "r", "token")
    assert acquired["ok"]
    assert await uow.activate_holding(pool, "token", intent["id"], 1, 130.0)

    pending_rows = await uow.pending_intents(pool)
    assert {row["id"] for row in pending_rows} == {pending["id"], intent["id"]}
    assert await uow.pending_intents(limit=0) == []
    assert len(await uow.pending_intents(limit=1)) == 1
    holdings = await uow.list_holdings(pool)
    assert len(holdings) == 1 and holdings[0]["status"] == "active"
    assert await uow.list_holdings(pool, statuses={"prepared"}) == []
    assert len(await uow.list_holdings(pool, statuses={"active"})) == 1
    assert await uow.list_holdings(pool, limit=0) == []
    assert await uow.get_holding(pool, "missing") is None

    release_intent = await _release_intent(uow, pool, "token", "released")
    await uow.commit_release(
        pool,
        "token",
        status="released",
        outcome="ok",
        used=1,
        released_at=600.0,
        intent_id=release_intent["id"],
        owner_id="owner",
        owner_generation=1,
        kind="release",
        now=600.0,
    )
    await _acquire(uow, other_pool, "r", "other-token", consumer=None)
    all_events = await uow.list_events(pool)
    assert len(all_events["events"]) == 2
    first_seq = all_events["events"][0]["seq"]
    assert all_events["cursor"] == all_events["latest_seq"]
    assert all_events["oldest_seq"] == first_seq
    assert isinstance(all_events["events"][0]["data"], dict)
    zero_page = await uow.list_events(pool, limit=0)
    assert zero_page["events"] == []
    assert zero_page["oldest_seq"] == all_events["oldest_seq"]
    assert zero_page["latest_seq"] == all_events["latest_seq"]
    page = await uow.list_events(pool, after_seq=first_seq, limit=1)
    assert len(page["events"]) == 1
    assert page["events"][0]["type"] == "lease_released"
    assert page["cursor"] == page["events"][0]["seq"]
    filtered = await uow.list_events(
        pool, type="lease_prepared", rid="r", limit=10
    )
    assert len(filtered["events"]) == 1
    assert filtered["events"][0]["data"]["token"] == "token"
    missing = await uow.list_events(pool, type="missing")
    assert missing["events"] == [] and missing["cursor"] == 0
    empty = await uow.list_events("no-such-pool")
    assert empty == {
        "events": [],
        "cursor": 0,
        "oldest_seq": 0,
        "latest_seq": 0,
    }


async def test_sqlite_reopen_preserves_transactional_state(tmp_path):
    path = str(tmp_path / "reopen.db")
    codec = SecretCodec(b"k" * 32)
    pool = "reopen"
    storage = SqliteStorage(path=path, codec=codec)
    uow = SqliteUnitOfWork(storage)
    await storage.put(pool, _resource("r"))
    intent, acquired = await _acquire(uow, pool, "r", "persistent")
    assert acquired["ok"]
    assert await uow.activate_holding(pool, "persistent", intent["id"], 1, 130.0)
    await storage.close()

    reopened = SqliteStorage(path=path, codec=codec)
    try:
        recovered = SqliteUnitOfWork(reopened)
        stored_intent = await recovered.get_intent(intent["id"])
        assert stored_intent is not None and stored_intent["status"] == "db_committed"
        holding = await recovered.get_holding(pool, "persistent")
        assert holding is not None and holding["status"] == "active"
        resource = await reopened.get(pool, "r")
        assert resource is not None
        assert resource.payload["nested"]["value"] == "r"
        assert resource.slots.used_slots == 1
        events = await recovered.list_events(pool)
        assert events["latest_seq"] == 1
        release_intent = await _release_intent(recovered, pool, "persistent", "released")
        released = await recovered.commit_release(
            pool,
            "persistent",
            status="released",
            outcome="ok",
            used=1,
            released_at=700.0,
            intent_id=release_intent["id"],
            owner_id="owner",
            owner_generation=1,
            kind="release",
            now=700.0,
        )
        assert released["ok"]
        assert await recovered.commit_release(
            pool,
            "persistent",
            status="released",
            outcome="ok",
            used=1,
            released_at=700.0,
            intent_id=release_intent["id"],
            owner_id="owner",
            owner_generation=1,
            kind="release",
            now=701.0,
        )
        assert await _count(reopened, "usage_facts", pool) == 1
        assert await _count(reopened, "pool_events", pool) == 2
    finally:
        await reopened.close()


async def test_sqlite_commit_acquire_rolls_back_every_write(backend, pool, monkeypatch):
    storage, uow, dialect = backend
    if dialect != "sqlite":
        pytest.skip("SQLite fault-injection hook")
    await storage.put(pool, _resource("r", mutex_group="group"))

    def fail_event(*args, **kwargs):
        raise RuntimeError("injected event failure")

    monkeypatch.setattr(uow, "_insert_event_sync", fail_event)
    intent = await _intent(uow, pool, "rollback")
    with pytest.raises(RuntimeError, match="injected event failure"):
        await uow.commit_acquire(
            intent["id"],
            token="rollback-token",
            rid="r",
            consumer="consumer",
            slots=1,
            started_at=100.0,
            expires_at=500.0,
            heartbeat_at=100.0,
            priority=0,
            use_limit=None,
            target=None,
            trace_id=None,
            affinity_key="affinity",
            consumer_limit=None,
            expected_version=1,
            now=120.0,
        )
    resource = await storage.get(pool, "r")
    assert resource is not None
    assert resource.version == 1 and resource.slots.used_slots == 0
    row = await _fetchone(
        storage,
        "SELECT * FROM resources WHERE pool = %s AND id = %s",
        (pool, "r"),
    )
    assert row["allocation_seq"] == 0
    stored_intent = await uow.get_intent(intent["id"])
    assert stored_intent is not None and stored_intent["status"] == "prepared"
    assert stored_intent["fence"] == 0
    for table in (
        "consumer_holdings",
        "consumer_counters",
        "mutex_holdings",
        "affinity_stats",
        "pool_events",
    ):
        assert await _count(storage, table, pool) == 0


async def test_sqlite_commit_release_rolls_back_every_write(backend, pool, monkeypatch):
    storage, uow, dialect = backend
    if dialect != "sqlite":
        pytest.skip("SQLite fault-injection hook")
    await storage.put(pool, _resource("r", mutex_group="group"))
    intent, acquired = await _acquire(uow, pool, "r", "rollback-release")
    assert acquired["ok"]
    assert await uow.activate_holding(
        pool, "rollback-release", intent["id"], 1, 130.0
    )

    release_intent = await _release_intent(uow, pool, "rollback-release", "released")

    def fail_event(*args, **kwargs):
        raise RuntimeError("injected release event failure")

    monkeypatch.setattr(uow, "_insert_event_sync", fail_event)
    with pytest.raises(RuntimeError, match="injected release event failure"):
        await uow.commit_release(
            pool,
            "rollback-release",
            status="released",
            outcome="ok",
            used=2,
            released_at=700.0,
            intent_id=release_intent["id"],
            owner_id="owner",
            owner_generation=1,
            kind="release",
            now=700.0,
        )
    holding = await uow.get_holding(pool, "rollback-release")
    assert holding is not None and holding["status"] == "active"
    assert holding["used"] == 0 and holding["released_at"] is None
    resource = await storage.get(pool, "r")
    assert resource is not None
    assert resource.slots.used_slots == 1 and resource.version == 2
    counter = await _fetchone(
        storage,
        "SELECT * FROM consumer_counters WHERE pool = %s AND consumer = %s",
        (pool, "consumer"),
    )
    assert counter["active_count"] == 1
    assert await _fetchone(
        storage,
        "SELECT * FROM mutex_holdings WHERE pool = %s AND token = %s",
        (pool, "rollback-release"),
    ) is not None
    assert await _count(storage, "usage_facts", pool) == 0
    assert await _count(storage, "pool_events", pool) == 1
    stored_intent = await uow.get_intent(release_intent["id"])
    assert stored_intent is not None and stored_intent["status"] == "prepared"


@pytest.mark.parametrize("status", ["released", "revoked", "expired"])
async def test_release_statuses(backend, pool, status: HoldingStatus):
    storage, uow, _ = backend
    await storage.put(pool, _resource("r"))
    intent, acquired = await _acquire(uow, pool, "r", f"token-{status}")
    assert acquired["ok"]
    assert await uow.activate_holding(pool, f"token-{status}", intent["id"], 1, 130.0)
    release_intent = await _release_intent(uow, pool, f"token-{status}", status)
    result = await uow.commit_release(
        pool,
        f"token-{status}",
        status=status,
        outcome="done",
        used=1,
        released_at=700.0,
        intent_id=release_intent["id"],
        owner_id="owner",
        owner_generation=1,
        kind=status,
        now=700.0,
    )
    assert result["ok"] and result["holding"]["status"] == status



async def test_invalid_inputs_and_missing_rows(backend, pool):
    storage, uow, _ = backend
    wrong_operation = await _intent(uow, pool, "wrong", operation="renew")
    wrong = await uow.commit_acquire(
        wrong_operation["id"],
        token="t",
        rid="r",
        consumer=None,
        slots=1,
        started_at=0.0,
        expires_at=1.0,
        heartbeat_at=0.0,
        priority=0,
        use_limit=None,
        target=None,
        trace_id=None,
        affinity_key=None,
        consumer_limit=None,
        expected_version=0,
        now=1.0,
    )
    assert not wrong["ok"] and wrong["reason"] == "intent_operation"
    assert not (await uow.commit_acquire(
        "missing",
        token="t",
        rid="r",
        consumer=None,
        slots=1,
        started_at=0.0,
        expires_at=1.0,
        heartbeat_at=0.0,
        priority=0,
        use_limit=None,
        target=None,
        trace_id=None,
        affinity_key=None,
        consumer_limit=None,
        expected_version=0,
        now=1.0,
    ))["ok"]
    missing = await uow.commit_release(
        pool,
        "missing",
        status="released",
        outcome="ok",
        used=0,
        released_at=1.0,
        intent_id="missing",
        owner_id="owner",
        owner_generation=0,
        kind="release",
        now=1.0,
    )
    assert not missing["ok"] and missing["reason"] == "intent_not_found"
    with pytest.raises(ValueError, match="release status"):
        await uow.commit_release(
            pool,
            "missing",
            status="active",
            outcome="ok",
            used=0,
            released_at=1.0,
            intent_id="missing",
            owner_id="owner",
            owner_generation=0,
            kind="release",
            now=1.0,
        )
    assert await storage.get(pool, "missing") is None
