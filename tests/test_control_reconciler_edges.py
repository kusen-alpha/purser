from __future__ import annotations

import json
import logging
import time
import uuid

from purser.core.state import ResourceState

pytest_plugins = ["test_control_integration"]




async def _sql(pool, sql: str, params=()) -> None:
    def run() -> None:
        with pool.storage._conn:
            pool.storage._conn.execute(sql, params)

    async with pool.storage._lock:
        await pool.storage._run_blocking(run)


async def _insert_intent(
    pool,
    operation: str,
    request: dict,
    *,
    lease_until: float | None = None,
) -> str:
    service = pool._lease.control
    store = service.store
    now = time.time()
    request_json = json.dumps(request, sort_keys=True, separators=(",", ":"))
    intent = await store.ensure_intent(
        pool.name,
        operation,
        f"{operation}:{uuid.uuid4().hex}",
        service._hash(request_json),
        request_json,
        service.owner_id,
        now,
        now - 10.0 if lease_until is None else lease_until,
    )
    return str(intent["id"])


async def _intent(pool, intent_id: str):
    return await pool._lease.control.operation(intent_id)


async def test_reconciler_expires_and_skips_holdings(control_instances) -> None:
    first, second = control_instances
    await first.enable_control_plane()
    await second.enable_control_plane()
    expired = await first.acquire(consumer="expired")
    await _sql(
        first,
        "UPDATE consumer_holdings SET expires_at = ? WHERE pool = ? AND token = ?",
        (time.time() - 5.0, first.name, expired.token),
    )
    await first._reconcile_leases(grace=0)
    holding = await first._lease.control.store.get_holding(first.name, expired.token)
    assert holding is not None and holding["status"] == "expired"
    resource = await first.get(expired.rid)
    assert resource is not None and resource.slots.used_slots == 0

    fresh = await first.acquire(consumer="fresh")
    await first._reconcile_leases(grace=100.0)
    holding = await first._lease.control.store.get_holding(first.name, fresh.token)
    assert holding is not None and holding["status"] == "active"

    future = await _insert_intent(
        first,
        "release",
        {"token": fresh.token},
        lease_until=time.time() + 300.0,
    )
    await first._reconcile_leases(grace=0)
    pending = await _intent(first, future)
    assert pending is not None and pending["status"] == "prepared"
    await first.release(fresh)


async def test_reconciler_resumes_missing_target_intents(control_instances) -> None:
    first, _ = control_instances
    await first.enable_control_plane()
    acquire_id = await _insert_intent(
        first, "acquire", {"rid": "missing-rid", "consumer": "c"}
    )
    release_id = await _insert_intent(
        first, "release", {"token": "missing-token"}
    )
    renew_id = await _insert_intent(
        first, "renew", {"token": "missing-token", "used": 1}
    )
    ban_id = await _insert_intent(
        first,
        "maintenance",
        {"action": "ban", "rid": "missing-rid"},
    )
    unknown_id = await _insert_intent(first, "unknown-op", {})
    await first._reconcile_leases(grace=0)
    for intent_id, message in (
        (acquire_id, "resource is missing"),
        (release_id, "holding is missing"),
        (renew_id, "holding is missing"),
        (ban_id, "resource is missing"),
        (unknown_id, "unsupported recovery operation"),
    ):
        intent = await _intent(first, intent_id)
        assert intent is not None
        assert intent["status"] == "failed", intent
        assert message in str(intent["error"]), intent


async def test_reconciler_resumes_release_expire_and_renew(control_instances) -> None:
    first, second = control_instances
    await first.enable_control_plane()
    await second.enable_control_plane()
    terminal = await first.acquire(consumer="terminal")
    await first.release(terminal)
    to_release = await first.acquire(consumer="to-release")
    to_expire = await second.acquire(consumer="to-expire")
    release_id = await _insert_intent(
        first, "release", {"token": to_release.token}
    )
    expire_id = await _insert_intent(
        first,
        "expire",
        {"token": to_expire.token, "outcome": "timeout"},
    )
    terminal_id = await _insert_intent(
        first, "release", {"token": terminal.token}
    )

    await first._reconcile_leases(grace=0)
    store = first._lease.control.store
    released = await store.get_holding(first.name, to_release.token)
    expired = await store.get_holding(first.name, to_expire.token)
    assert released is not None and released["status"] == "released"
    assert expired is not None and expired["status"] == "expired"
    assert (await first.get(to_release.rid)).slots.used_slots == 0
    assert (await first.get(to_expire.rid)).slots.used_slots == 0
    await first._reconcile_leases(grace=0)
    for intent_id in (release_id, expire_id, terminal_id):
        intent = await _intent(first, intent_id)
        assert intent is not None
        assert intent["status"] == "succeeded", intent

    to_renew = await first.acquire(consumer="to-renew")
    renew_id = await _insert_intent(
        first,
        "renew",
        {
            "token": to_renew.token,
            "expires_at": time.time() + 120.0,
            "used": 2,
        },
    )
    await first._reconcile_leases(grace=0)
    renewed = await store.get_holding(first.name, to_renew.token)
    assert renewed is not None and renewed["status"] == "active"
    assert renewed["used"] == 2
    intent = await _intent(first, renew_id)
    assert intent is not None and intent["status"] == "succeeded", intent
    await first.release(to_renew)


async def test_reconciler_resumes_maintenance_ban(control_instances) -> None:
    first, _ = control_instances
    await first.enable_control_plane()
    lease = await first.acquire(consumer="holder")
    other = "r-0" if lease.rid == "r-1" else "r-1"
    await _sql(
        first,
        "UPDATE resources SET state = ? WHERE pool = ? AND id = ?",
        ("banned", first.name, lease.rid),
    )
    normal_id = await _insert_intent(
        first,
        "maintenance",
        {
            "action": "ban",
            "rid": other,
            "reason": "operator ban",
            "operator": "ops",
        },
    )
    existing_id = await _insert_intent(
        first, "maintenance", {"action": "ban", "rid": lease.rid}
    )
    await first._reconcile_leases(grace=0)
    normal = await first.get(other)
    banned = await first.get(lease.rid)
    assert normal is not None and normal.state is ResourceState.BANNED
    assert banned is not None and banned.state is ResourceState.BANNED
    holding = await first._lease.control.store.get_holding(first.name, lease.token)
    assert holding is not None and holding["status"] == "revoked"
    for intent_id in (normal_id, existing_id):
        intent = await _intent(first, intent_id)
        assert intent is not None and intent["status"] == "succeeded", intent


async def test_reconciler_logs_resume_failure(control_instances, caplog) -> None:
    first, _ = control_instances
    await first.enable_control_plane()
    lease = await first.acquire(consumer="renew-fail")
    intent_id = await _insert_intent(
        first, "renew", {"token": lease.token, "used": 1}
    )
    with caplog.at_level(logging.ERROR, logger="purser"):
        await first._reconcile_leases(grace=0)
    assert any(
        "failed to recover intent" in record.getMessage() for record in caplog.records
    )
    intent = await _intent(first, intent_id)
    assert intent is not None and intent["status"] == "prepared"
    await first.release(lease)
