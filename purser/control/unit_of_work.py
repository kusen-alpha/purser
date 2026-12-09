"""Transactional SQL control-plane operations.

The SQLite implementation serializes writers with ``BEGIN IMMEDIATE``.  MySQL
uses row locks in a fixed consumer-counter -> mutex -> resource order.  Both
backends keep intent, holding, slot accounting and the outbox event in one
transaction so a crash cannot expose a partially committed acquisition.
"""

from __future__ import annotations

import json
import sqlite3
import time
import uuid
from collections.abc import Awaitable, Callable, Iterable, Mapping
from functools import partial
from typing import Any, TypeVar, cast

from purser.backends.mysql import MySqlStorage
from purser.backends.serde import STORAGE_COLUMNS, serialize_row
from purser.backends.sqlite import SqliteStorage
from purser.control.contracts import (
    CONTROL_PROTOCOL_VERSION,
    AffinityStatView,
    HoldingStatus,
    HoldingView,
    IntentStatus,
    IntentView,
    OperationKind,
)
from purser.core.resource import Resource
from purser.core.state import Event, ResourceState, StateContext, StateMachine
from purser.errors import BadConfig, IntentConflict

_T = TypeVar("_T")
_PENDING: tuple[IntentStatus, ...] = (
    "prepared",
    "db_committed",
    "coord_confirmed",
    "dispatched",
    "compensating",
)
_TERMINAL_HOLDINGS = frozenset({"released", "revoked", "expired"})


def _legacy_holdings(
    pool: str,
    leases: Iterable[Mapping[str, Any]],
    resources: Mapping[str, Mapping[str, Any]],
    used_slots: Mapping[str, int],
) -> list[tuple[Any, ...]]:
    rows: list[tuple[Any, ...]] = []
    totals = {rid: 0 for rid in resources}
    tokens: set[str] = set()
    mutexes: set[tuple[str, str]] = set()
    consumers: dict[str, int] = {}
    for lease in leases:
        rid = str(lease["rid"])
        token = str(lease["token"])
        consumer = lease.get("consumer")
        slots = int(lease["slots"])
        if lease.get("pool") != pool or rid not in resources or slots <= 0:
            raise BadConfig("legacy lease does not match the drained pool")
        if token in tokens:
            raise BadConfig(f"duplicate legacy lease token {token!r}")
        tokens.add(token)
        totals[rid] += slots
        if consumer is not None:
            consumers[str(consumer)] = consumers.get(str(consumer), 0) + 1
            mutex_group = resources[rid].get("mutex_group")
            if mutex_group is not None:
                mutex_key = (str(consumer), str(mutex_group))
                if mutex_key in mutexes:
                    raise BadConfig("legacy leases violate a consumer mutex")
                mutexes.add(mutex_key)
        rows.append(
            (
                pool,
                rid,
                token,
                consumer,
                slots,
                "active",
                float(lease["started_at"]),
                float(lease["expires_at"]),
                float(lease["heartbeat_at"]),
                int(lease.get("priority") or 0),
                lease.get("use_limit"),
                int(lease.get("used") or 0),
                lease.get("target"),
                lease.get("trace_id"),
                str(uuid.uuid5(uuid.NAMESPACE_URL, f"purser:legacy:{pool}:{token}")),
                0,
                0,
                str(lease.get("outcome") or "ok"),
                None,
                None,
            )
        )
    if totals != used_slots:
        raise BadConfig(
            "legacy Redis leases do not match SQL used_slots; refusing cutover"
        )
    return rows


def _expected_accounting(
    resources: Iterable[Mapping[str, Any]],
    holdings: Iterable[Mapping[str, Any]],
) -> tuple[
    dict[str, int],
    dict[str, int],
    dict[tuple[str, str], tuple[str, str]],
]:
    resource_rows = list(resources)
    by_rid = {str(row["id"]): row for row in resource_rows}
    slots = {rid: 0 for rid in by_rid}
    counters: dict[str, int] = {}
    mutexes: dict[tuple[str, str], tuple[str, str]] = {}
    for holding in holdings:
        rid = str(holding["rid"])
        if rid in slots:
            slots[rid] += int(holding["slots"])
        consumer = holding["consumer"]
        resource = by_rid.get(rid)
        if consumer is not None:
            key = str(consumer)
            counters[key] = counters.get(key, 0) + 1
            if resource is not None and resource["mutex_group"] is not None:
                mutexes[(key, str(resource["mutex_group"]))] = (
                    rid,
                    str(holding["token"]),
                )
    return slots, counters, mutexes


def _repaired_resource_state(resource: Mapping[str, Any], used: int) -> str:
    state = str(resource["state"])
    if state not in {"idle", "active", "full"}:
        return state
    maximum = int(resource["max_slots"])
    if used == 0:
        return str(ResourceState.IDLE.value)
    if used < maximum:
        return str(ResourceState.ACTIVE.value)
    return str(ResourceState.FULL.value)


def _intent_view(row: Mapping[str, Any]) -> IntentView:
    expected = row["expected_version"]
    return cast(
        IntentView,
        {
            "id": str(row["id"]),
            "pool": str(row["pool"]),
            "operation": cast(OperationKind, str(row["operation"])),
            "idem_key": str(row["idem_key"]),
            "request_hash": str(row["request_hash"]),
            "request_json": str(row["request_json"]),
            "result_json": row["result_json"],
            "status": cast(IntentStatus, str(row["status"])),
            "expected_version": int(expected) if expected is not None else None,
            "fence": int(row["fence"]),
            "owner_id": str(row["owner_id"]),
            "owner_generation": int(row["owner_generation"]),
            "lease_until": float(row["lease_until"]),
            "attempts": int(row["attempts"]),
            "next_attempt_at": float(row["next_attempt_at"]),
            "error": row["error"],
            "created_at": float(row["created_at"]),
            "updated_at": float(row["updated_at"]),
            "finished_at": (
                float(row["finished_at"]) if row["finished_at"] is not None else None
            ),
        },
    )


def _holding_view(row: Mapping[str, Any]) -> HoldingView:
    return cast(
        HoldingView,
        {
            "pool": str(row["pool"]),
            "rid": str(row["rid"]),
            "token": str(row["token"]),
            "consumer": row["consumer"],
            "slots": int(row["slots"]),
            "status": cast(HoldingStatus, str(row["status"])),
            "started_at": float(row["started_at"]),
            "expires_at": float(row["expires_at"]),
            "heartbeat_at": float(row["heartbeat_at"]),
            "priority": int(row["priority"]),
            "use_limit": (
                int(row["use_limit"]) if row["use_limit"] is not None else None
            ),
            "used": int(row["used"]),
            "target": row["target"],
            "trace_id": row["trace_id"],
            "intent_id": str(row["intent_id"]),
            "resource_fence": int(row["resource_fence"]),
            "owner_generation": int(row["owner_generation"]),
            "outcome": row["outcome"],
            "released_at": (
                float(row["released_at"]) if row["released_at"] is not None else None
            ),
            "lease_snapshot_ciphertext": row["lease_snapshot_ciphertext"],
        },
    )


def _affinity_view(row: Mapping[str, Any]) -> AffinityStatView:
    return cast(
        AffinityStatView,
        {
            "pool": str(row["pool"]),
            "affinity_key": str(row["affinity_key"]),
            "rid": str(row["rid"]),
            "score": float(row["score"]),
            "last_used_at": float(row["last_used_at"]),
            "version": int(row["version"]),
        },
    )


def _event_view(row: Mapping[str, Any], *, decode_data: bool = False) -> dict[str, Any]:
    data: Any = str(row["data"])
    if decode_data:
        data = json.loads(data)
    return {
        "seq": int(row["seq"]),
        "event_id": str(row["event_id"]),
        "pool": str(row["pool"]),
        "type": str(row["type"]),
        "rid": row["rid"],
        "intent_id": row["intent_id"],
        "aggregate_version": int(row["aggregate_version"]),
        "data": data,
        "trace_id": row["trace_id"],
        "created_at": float(row["created_at"]),
    }


def _acquire_failure(reason: str) -> dict[str, Any]:
    return {
        "ok": False,
        "reason": reason,
        "resource": None,
        "holding": None,
        "event": None,
    }


def _release_failure(reason: str) -> dict[str, Any]:
    return {
        "ok": False,
        "reason": reason,
        "already_terminal": False,
        "holding": None,
        "resource": None,
        "event": None,
    }


def _validate_release_intent(
    row: Mapping[str, Any] | None,
    token: str,
    owner_id: str,
    owner_generation: int,
) -> str | None:
    if row is None:
        return "intent_not_found"
    intent = _intent_view(row)
    if intent["operation"] not in ("release", "revoke", "expire"):
        return "intent_operation"
    if json.loads(intent["request_json"]).get("token") != token:
        return "intent_token"
    if (
        intent["owner_id"] != owner_id
        or intent["owner_generation"] != owner_generation
    ):
        return "stale_owner"
    return None


def _resource_values(
    storage: SqliteStorage | MySqlStorage, resource: Resource, now: float
) -> tuple[Any, ...]:
    serialized = serialize_row(
        resource,
        codec=storage._codec,
        secret_fields=storage.secret_fields,
        updated_at=now,
    )
    return tuple(serialized[column] for column in STORAGE_COLUMNS)


def _apply_acquire(resource: Resource, slots: int, now: float) -> None:
    used_before = resource.slots.used_slots
    resource.state = StateMachine.trigger(
        resource.state,
        Event.ACQUIRE,
        ctx=StateContext(
            used_slots=used_before,
            slots=slots,
            max_slots=resource.slots.max_slots,
        ),
    )
    resource.slots.acquire(slots)
    resource.meta.last_used_at = now
    resource.meta.updated_at = now


def _apply_release(
    resource: Resource, holding: HoldingView, resource_fence: int, now: float
) -> tuple[bool, str | None]:
    """Return slots only when this holding predates the current allocation.

    Several live holdings can share a resource, so equality with the latest
    allocation fence would incorrectly strand every lease except the newest.
    A fence greater than ``allocation_seq`` is the stale-write case.
    """

    if holding["resource_fence"] > resource_fence:
        return False, "stale_fence"
    if resource.slots.used_slots < holding["slots"]:
        return False, "resource_slots_missing"
    used_before = resource.slots.used_slots
    return_slots = holding["slots"]
    resource.slots.release(return_slots)
    if resource.state is ResourceState.DRAINING:
        resource.state = (
            ResourceState.ARCHIVED
            if resource.slots.used_slots == 0
            else ResourceState.DRAINING
        )
    elif resource.state in (ResourceState.ACTIVE, ResourceState.FULL):
        resource.state = StateMachine.trigger(
            resource.state,
            Event.RELEASE,
            ctx=StateContext(
                used_slots=used_before,
                slots=return_slots,
                max_slots=resource.slots.max_slots,
            ),
        )
    resource.meta.updated_at = now
    return True, None


class SqliteUnitOfWork:
    """SQLite control transactions sharing a :class:`SqliteStorage` lock."""

    def __init__(self, storage: SqliteStorage) -> None:
        self._storage = storage

    def _transaction_sync(
        self, fn: Callable[..., _T], *args: Any, **kwargs: Any
    ) -> _T:
        conn = self._storage._conn
        conn.execute("BEGIN IMMEDIATE")
        try:
            result = fn(*args, **kwargs)
            conn.commit()
            return result
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise

    async def _run(
        self, fn: Callable[..., _T], *args: Any, **kwargs: Any
    ) -> _T:
        async with self._storage._lock:
            return cast(
                _T,
                await self._storage._run_blocking(
                    self._storage._retry_locked,
                    partial(self._transaction_sync, fn, *args, **kwargs),
                ),
            )

    def _ensure_intent_sync(
        self,
        pool: str,
        operation: OperationKind,
        idem_key: str,
        request_hash: str,
        request_json: str,
        owner_id: str,
        now: float,
        lease_until: float,
    ) -> IntentView:
        conn = self._storage._conn
        intent_id = str(uuid.uuid4())
        try:
            conn.execute(
                """
                INSERT INTO operation_intents (
                    id, pool, operation, idem_key, request_hash, request_json,
                    result_json, status, expected_version, fence, owner_id,
                    owner_generation, lease_until, attempts, next_attempt_at,
                    error, created_at, updated_at, finished_at
                ) VALUES (?, ?, ?, ?, ?, ?, NULL, 'prepared', NULL, 0, ?, 0,
                          ?, 0, ?, NULL, ?, ?, NULL)
                """,
                (
                    intent_id,
                    pool,
                    operation,
                    idem_key,
                    request_hash,
                    request_json,
                    owner_id,
                    lease_until,
                    now,
                    now,
                    now,
                ),
            )
        except sqlite3.IntegrityError:
            row = conn.execute(
                "SELECT * FROM operation_intents "
                "WHERE pool = ? AND operation = ? AND idem_key = ?",
                (pool, operation, idem_key),
            ).fetchone()
            if row is None:
                raise
        else:
            row = conn.execute(
                "SELECT * FROM operation_intents WHERE id = ?", (intent_id,)
            ).fetchone()
        assert row is not None
        view = _intent_view(row)
        if view["request_hash"] != request_hash:
            raise IntentConflict(
                f"intent {view['id']!r} already uses a different request hash"
            )
        return view

    async def ensure_intent(
        self,
        pool: str,
        operation: OperationKind,
        idem_key: str,
        request_hash: str,
        request_json: str,
        owner_id: str,
        now: float,
        lease_until: float,
    ) -> IntentView:
        return await self._run(
            self._ensure_intent_sync,
            pool,
            operation,
            idem_key,
            request_hash,
            request_json,
            owner_id,
            now,
            lease_until,
        )

    def _enable_control_plane_sync(
        self,
        pool: str,
        legacy_leases: Iterable[Mapping[str, Any]] | None = None,
    ) -> int:
        conn = self._storage._conn
        row = conn.execute(
            "SELECT protocol_version FROM pool_bindings WHERE pool = ?", (pool,)
        ).fetchone()
        if row is None:
            raise BadConfig(f"pool {pool!r} is not bound")
        version = int(row["protocol_version"] or 1)
        if version >= CONTROL_PROTOCOL_VERSION:
            return version
        resource_rows = conn.execute(
            "SELECT id, mutex_group, used_slots FROM resources WHERE pool = ?",
            (pool,),
        ).fetchall()
        resources = {str(item["id"]): dict(item) for item in resource_rows}
        used_slots = {rid: int(item["used_slots"]) for rid, item in resources.items()}
        durable_slots = int(
            conn.execute(
                "SELECT COALESCE(SUM(slots), 0) FROM consumer_holdings "
                "WHERE pool = ? AND status IN ('prepared', 'active', 'releasing')",
                (pool,),
            ).fetchone()[0]
        )
        pending = conn.execute(
            "SELECT COUNT(*) FROM operation_intents WHERE pool = ? "
            "AND status IN ('prepared', 'db_committed', 'coord_confirmed', "
            "'dispatched', 'compensating')",
            (pool,),
        ).fetchone()[0]
        if durable_slots or pending:
            raise BadConfig(
                f"pool {pool!r} must be drained before enabling control-plane v2"
            )
        if legacy_leases is None:
            if any(used_slots.values()):
                raise BadConfig(
                    f"pool {pool!r} must be drained before enabling control-plane v2"
                )
        else:
            holdings = _legacy_holdings(
                pool, legacy_leases, resources, used_slots
            )
            conn.executemany(
                "INSERT INTO consumer_holdings (pool, rid, token, consumer, slots, "
                "status, started_at, expires_at, heartbeat_at, priority, use_limit, "
                "used, target, trace_id, intent_id, resource_fence, owner_generation, "
                "outcome, released_at, lease_snapshot_ciphertext) VALUES "
                "(" + ",".join("?" for _ in range(20)) + ")",
                holdings,
            )
            consumers: dict[str, int] = {}
            for holding in holdings:
                if holding[3] is not None:
                    consumer = str(holding[3])
                    consumers[consumer] = consumers.get(consumer, 0) + 1
                mutex_group = resources[str(holding[1])].get("mutex_group")
                if holding[3] is not None and mutex_group is not None:
                    conn.execute(
                        "INSERT INTO mutex_holdings "
                        "(pool, consumer, mutex_group, rid, token, fence) "
                        "VALUES (?, ?, ?, ?, ?, ?)",
                        (pool, holding[3], mutex_group, holding[1], holding[2], 0),
                    )
            for consumer, count in consumers.items():
                conn.execute(
                    "INSERT INTO consumer_counters "
                    "(pool, consumer, active_count, version, updated_at) "
                    "VALUES (?, ?, ?, 0, ?) "
                    "ON CONFLICT(pool, consumer) DO UPDATE SET "
                    "active_count = excluded.active_count, "
                    "version = consumer_counters.version + 1, "
                    "updated_at = excluded.updated_at",
                    (pool, consumer, count, time.time()),
                )
        conn.execute(
            "UPDATE pool_bindings SET protocol_version = ? WHERE pool = ? "
            "AND protocol_version < ?",
            (CONTROL_PROTOCOL_VERSION, pool, CONTROL_PROTOCOL_VERSION),
        )
        return CONTROL_PROTOCOL_VERSION

    async def enable_control_plane(
        self,
        pool: str,
        *,
        legacy_leases: Iterable[Mapping[str, Any]] | None = None,
    ) -> int:
        leases = tuple(legacy_leases) if legacy_leases is not None else None
        return await self._run(self._enable_control_plane_sync, pool, leases)

    def _get_intent_sync(self, intent_id: str) -> IntentView | None:
        row = self._storage._conn.execute(
            "SELECT * FROM operation_intents WHERE id = ?", (intent_id,)
        ).fetchone()
        return _intent_view(row) if row is not None else None

    async def get_intent(self, intent_id: str) -> IntentView | None:
        return await self._run(self._get_intent_sync, intent_id)

    async def get_intent_by_idem(
        self, pool: str, operation: OperationKind, idem_key: str
    ) -> IntentView | None:
        def load() -> IntentView | None:
            row = self._storage._conn.execute(
                "SELECT * FROM operation_intents "
                "WHERE pool = ? AND operation = ? AND idem_key = ?",
                (pool, operation, idem_key),
            ).fetchone()
            return _intent_view(row) if row is not None else None

        return await self._run(load)

    def _claim_intent_sync(
        self, intent_id: str, owner_id: str, now: float, lease_until: float
    ) -> IntentView | None:
        conn = self._storage._conn
        placeholders = ", ".join("?" for _ in _PENDING)
        cursor = conn.execute(
            f"""
            UPDATE operation_intents
            SET owner_id = ?, owner_generation = owner_generation + 1,
                attempts = attempts + 1, lease_until = ?, next_attempt_at = ?,
                updated_at = ?
            WHERE id = ? AND status IN ({placeholders})
              AND (owner_id = ? OR lease_until <= ?)
            """,
            (
                owner_id,
                lease_until,
                now,
                now,
                intent_id,
                *(_PENDING),
                owner_id,
                now,
            ),
        )
        if cursor.rowcount != 1:
            return None
        return self._get_intent_sync(intent_id)

    async def claim_intent(
        self, intent_id: str, owner_id: str, now: float, lease_until: float
    ) -> IntentView | None:
        return await self._run(
            self._claim_intent_sync, intent_id, owner_id, now, lease_until
        )

    def _set_intent_status_sync(
        self,
        intent_id: str,
        status: IntentStatus,
        owner_id: str,
        owner_generation: int,
        result_json: str | None,
        error: str | None,
        finished: bool,
        now: float,
    ) -> bool:
        assignments = ["status = ?", "updated_at = ?"]
        params: list[Any] = [status, now]
        if result_json is not None:
            assignments.append("result_json = ?")
            params.append(result_json)
        if error is not None:
            assignments.append("error = ?")
            params.append(error)
        if finished:
            assignments.append("finished_at = ?")
            params.append(now)
        cursor = self._storage._conn.execute(
            f"UPDATE operation_intents SET {', '.join(assignments)} "
            "WHERE id = ? AND owner_id = ? AND owner_generation = ?",
            (*params, intent_id, owner_id, owner_generation),
        )
        return bool(cursor.rowcount == 1)

    async def set_intent_status(
        self,
        intent_id: str,
        status: IntentStatus,
        owner_id: str,
        owner_generation: int,
        *,
        result_json: str | None = None,
        error: str | None = None,
        finished: bool = False,
        now: float,
    ) -> bool:
        return await self._run(
            self._set_intent_status_sync,
            intent_id,
            status,
            owner_id,
            owner_generation,
            result_json,
            error,
            finished,
            now,
        )

    def _abort_intent_sync(
        self, intent_id: str, owner_id: str, owner_generation: int, now: float
    ) -> bool:
        cursor = self._storage._conn.execute(
            """
            UPDATE operation_intents
            SET status = 'aborted', updated_at = ?, finished_at = ?
            WHERE id = ? AND owner_id = ? AND owner_generation = ?
              AND status = 'prepared'
              AND NOT EXISTS (
                  SELECT 1 FROM consumer_holdings WHERE intent_id = ?
              )
            """,
            (now, now, intent_id, owner_id, owner_generation, intent_id),
        )
        return bool(cursor.rowcount == 1)

    async def abort_intent(
        self, intent_id: str, owner_id: str, owner_generation: int, now: float
    ) -> bool:
        return await self._run(
            self._abort_intent_sync, intent_id, owner_id, owner_generation, now
        )

    def _get_holding_sync(self, pool: str, token: str) -> HoldingView | None:
        row = self._storage._conn.execute(
            "SELECT * FROM consumer_holdings WHERE pool = ? AND token = ?",
            (pool, token),
        ).fetchone()
        return _holding_view(row) if row is not None else None

    async def get_holding(self, pool: str, token: str) -> HoldingView | None:
        return await self._run(self._get_holding_sync, pool, token)

    def _write_resource_sync(
        self,
        pool: str,
        resource: Resource,
        *,
        expected_version: int,
        allocation_seq: int,
        now: float,
    ) -> bool:
        assignments = ", ".join(f"{column} = ?" for column in STORAGE_COLUMNS)
        cursor = self._storage._conn.execute(
            f"UPDATE resources SET {assignments}, allocation_seq = ?, "
            "version = version + 1 WHERE pool = ? AND id = ? AND version = ?",
            (
                *_resource_values(self._storage, resource, now),
                allocation_seq,
                pool,
                resource.id,
                expected_version,
            ),
        )
        if cursor.rowcount == 1:
            resource.version = expected_version + 1
        return bool(cursor.rowcount == 1)

    def _resource_sync(self, pool: str, rid: str) -> tuple[Resource, int] | None:
        row = self._storage._conn.execute(
            "SELECT * FROM resources WHERE pool = ? AND id = ?", (pool, rid)
        ).fetchone()
        if row is None:
            return None
        return self._storage._deserialize(row), int(row["allocation_seq"])

    def _insert_event_sync(
        self,
        pool: str,
        event_type: str,
        rid: str | None,
        intent_id: str | None,
        aggregate_version: int,
        data: dict[str, Any],
        trace_id: str | None,
        now: float,
    ) -> dict[str, Any]:
        conn = self._storage._conn
        cursor = conn.execute(
            """
            INSERT INTO pool_events (
                event_id, pool, type, rid, intent_id, aggregate_version,
                data, trace_id, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                str(uuid.uuid4()),
                pool,
                event_type,
                rid,
                intent_id,
                aggregate_version,
                json.dumps(data, sort_keys=True),
                trace_id,
                now,
            ),
        )
        row = conn.execute(
            "SELECT * FROM pool_events WHERE seq = ?", (cursor.lastrowid,)
        ).fetchone()
        assert row is not None
        return _event_view(row)

    def _commit_acquire_sync(
        self,
        intent_id: str,
        *,
        token: str,
        rid: str,
        consumer: str | None,
        slots: int,
        started_at: float,
        expires_at: float,
        heartbeat_at: float,
        priority: int,
        use_limit: int | None,
        target: str | None,
        trace_id: str | None,
        affinity_key: str | None,
        consumer_limit: int | None,
        allow_duplicate: bool,
        expected_version: int,
        now: float,
        owner_id: str | None = None,
        owner_generation: int | None = None,
    ) -> dict[str, Any]:
        conn = self._storage._conn
        intent_row = conn.execute(
            "SELECT * FROM operation_intents WHERE id = ?", (intent_id,)
        ).fetchone()
        if intent_row is None:
            return _acquire_failure("intent_not_found")
        intent = _intent_view(intent_row)
        if intent["operation"] != "acquire":
            return _acquire_failure("intent_operation")
        if owner_id is not None or owner_generation is not None:
            if (
                intent["owner_id"] != owner_id
                or intent["owner_generation"] != owner_generation
            ):
                return _acquire_failure("stale_owner")
        pool = intent["pool"]
        holding_row = conn.execute(
            "SELECT * FROM consumer_holdings WHERE pool = ? AND token = ?",
            (pool, token),
        ).fetchone()
        if holding_row is not None:
            holding = _holding_view(holding_row)
            if holding["intent_id"] != intent_id or holding["rid"] != rid:
                return _acquire_failure("token_conflict")
            if intent["status"] not in ("db_committed", "coord_confirmed", "dispatched"):
                return _acquire_failure("intent_not_prepared")
            loaded_resource = self._resource_sync(pool, rid)
            resource = loaded_resource[0] if loaded_resource is not None else None
            return {
                "ok": True,
                "reason": "already_committed",
                "resource": resource,
                "holding": holding,
                "event": None,
            }
        if intent["status"] != "prepared":
            return _acquire_failure("intent_not_prepared")
        if intent["lease_until"] <= now:
            return _acquire_failure("intent_expired")

        mutex_hint: str | None = None
        hint_row = conn.execute(
            "SELECT mutex_group FROM resources WHERE pool = ? AND id = ?",
            (pool, rid),
        ).fetchone()
        if hint_row is not None:
            mutex_hint = hint_row["mutex_group"]

        if consumer is not None:
            if not allow_duplicate:
                duplicate = conn.execute(
                    "SELECT 1 FROM consumer_holdings WHERE pool = ? AND consumer = ? "
                    "AND rid = ? AND status IN ('prepared', 'active', 'releasing') "
                    "LIMIT 1",
                    (pool, consumer, rid),
                ).fetchone()
                if duplicate is not None:
                    return _acquire_failure("duplicate_hold")
            counter_row = conn.execute(
                "SELECT * FROM consumer_counters WHERE pool = ? AND consumer = ?",
                (pool, consumer),
            ).fetchone()
            active_count = int(counter_row["active_count"]) if counter_row else 0
            if consumer_limit is not None and active_count + 1 > consumer_limit:
                return _acquire_failure("consumer_limit")
            if mutex_hint is not None:
                mutex_row = conn.execute(
                    "SELECT * FROM mutex_holdings "
                    "WHERE pool = ? AND consumer = ? AND mutex_group = ?",
                    (pool, consumer, mutex_hint),
                ).fetchone()
                if mutex_row is not None:
                    return _acquire_failure("mutex_conflict")

        loaded_resource = self._resource_sync(pool, rid)
        if loaded_resource is None:
            return _acquire_failure("resource_not_found")
        resource, allocation_seq = loaded_resource
        mutex_group = resource.mutex_group
        if (
            consumer is not None
            and mutex_group is not None
            and mutex_group != mutex_hint
        ):
            mutex_row = conn.execute(
                "SELECT * FROM mutex_holdings "
                "WHERE pool = ? AND consumer = ? AND mutex_group = ?",
                (pool, consumer, mutex_group),
            ).fetchone()
            if mutex_row is not None:
                return _acquire_failure("mutex_conflict")
        if resource.state not in (ResourceState.IDLE, ResourceState.ACTIVE):
            return _acquire_failure("resource_state")
        if not resource.slots.can_acquire(slots):
            return _acquire_failure("slots_unavailable")
        if resource.version != expected_version:
            return _acquire_failure("version_conflict")

        fence = allocation_seq + 1
        if consumer is not None:
            conn.execute(
                """
                INSERT INTO consumer_counters (
                    pool, consumer, active_count, version, updated_at
                ) VALUES (?, ?, 0, 0, ?)
                ON CONFLICT(pool, consumer) DO NOTHING
                """,
                (pool, consumer, now),
            )
            conn.execute(
                """
                UPDATE consumer_counters
                SET active_count = active_count + 1, version = version + 1,
                    updated_at = ? WHERE pool = ? AND consumer = ?
                """,
                (now, pool, consumer),
            )
            if mutex_group is not None:
                conn.execute(
                    """
                    INSERT INTO mutex_holdings (
                        pool, consumer, mutex_group, rid, token, fence
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (pool, consumer, mutex_group, rid, token, fence),
                )
        _apply_acquire(resource, slots, now)
        if not self._write_resource_sync(
            pool,
            resource,
            expected_version=expected_version,
            allocation_seq=fence,
            now=now,
        ):
            return _acquire_failure("version_conflict")
        conn.execute(
            """
            INSERT INTO consumer_holdings (
                pool, rid, token, consumer, slots, status, started_at,
                expires_at, heartbeat_at, priority, use_limit, used, target,
                trace_id, intent_id, resource_fence, owner_generation,
                outcome, released_at, lease_snapshot_ciphertext
            ) VALUES (?, ?, ?, ?, ?, 'prepared', ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?,
                      NULL, NULL, NULL)
            """,
            (
                pool,
                rid,
                token,
                consumer,
                slots,
                started_at,
                expires_at,
                heartbeat_at,
                priority,
                use_limit,
                target,
                trace_id,
                intent_id,
                fence,
                intent["owner_generation"],
            ),
        )
        if affinity_key is not None:
            conn.execute(
                """
                INSERT INTO affinity_stats (
                    pool, affinity_key, rid, score, last_used_at, version
                ) VALUES (?, ?, ?, 1, ?, 1)
                ON CONFLICT(pool, affinity_key, rid) DO UPDATE SET
                    score = affinity_stats.score + 1,
                    last_used_at = excluded.last_used_at,
                    version = affinity_stats.version + 1
                """,
                (pool, affinity_key, rid, now),
            )
        event = self._insert_event_sync(
            pool,
            "lease_prepared",
            rid,
            intent_id,
            resource.version,
            {
                "token": token,
                "rid": rid,
                "consumer": consumer,
                "slots": slots,
                "fence": fence,
                "status": "prepared",
            },
            trace_id,
            now,
        )
        result_json = json.dumps({"token": token, "rid": rid, "fence": fence})
        conn.execute(
            """
            UPDATE operation_intents
            SET status = 'db_committed', expected_version = ?, fence = ?,
                result_json = ?, updated_at = ?
            WHERE id = ? AND status = 'prepared'
            """,
            (expected_version, fence, result_json, now, intent_id),
        )
        committed_holding = self._get_holding_sync(pool, token)
        assert committed_holding is not None
        return {
            "ok": True,
            "reason": "committed",
            "resource": resource,
            "holding": committed_holding,
            "event": event,
        }

    async def commit_acquire(
        self,
        intent_id: str,
        *,
        token: str,
        rid: str,
        consumer: str | None,
        slots: int,
        started_at: float,
        expires_at: float,
        heartbeat_at: float,
        priority: int,
        use_limit: int | None,
        target: str | None,
        trace_id: str | None,
        affinity_key: str | None,
        consumer_limit: int | None,
        allow_duplicate: bool = False,
        expected_version: int,
        now: float,
        owner_id: str | None = None,
        owner_generation: int | None = None,
    ) -> dict[str, Any]:
        return await self._run(
            self._commit_acquire_sync,
            intent_id,
            token=token,
            rid=rid,
            consumer=consumer,
            slots=slots,
            started_at=started_at,
            expires_at=expires_at,
            heartbeat_at=heartbeat_at,
            priority=priority,
            use_limit=use_limit,
            target=target,
            trace_id=trace_id,
            affinity_key=affinity_key,
            consumer_limit=consumer_limit,
            allow_duplicate=allow_duplicate,
            expected_version=expected_version,
            now=now,
            owner_id=owner_id,
            owner_generation=owner_generation,
        )

    def _activate_holding_sync(
        self, pool: str, token: str, intent_id: str, owner_generation: int, now: float
    ) -> bool:
        cursor = self._storage._conn.execute(
            """
            UPDATE consumer_holdings
            SET status = 'active', heartbeat_at = ?
            WHERE pool = ? AND token = ? AND intent_id = ?
              AND owner_generation = ? AND status IN ('prepared', 'active')
            """,
            (now, pool, token, intent_id, owner_generation),
        )
        return bool(cursor.rowcount == 1)

    async def activate_holding(
        self,
        pool: str,
        token: str,
        intent_id: str,
        owner_generation: int,
        now: float,
    ) -> bool:
        return await self._run(
            self._activate_holding_sync,
            pool,
            token,
            intent_id,
            owner_generation,
            now,
        )

    async def repair_accounting(self, pool: str) -> int:
        return await self._run(self._repair_accounting_sync, pool)

    def _repair_accounting_sync(self, pool: str) -> int:
        conn = self._storage._conn
        holdings = conn.execute(
            "SELECT * FROM consumer_holdings WHERE pool = ? AND status IN "
            "('prepared', 'active', 'releasing')",
            (pool,),
        ).fetchall()
        resources = conn.execute(
            "SELECT * FROM resources WHERE pool = ?", (pool,)
        ).fetchall()
        slots, counters, mutexes = _expected_accounting(resources, holdings)
        repaired = 0
        for resource in resources:
            rid = str(resource["id"])
            used = slots[rid]
            if int(resource["used_slots"]) == used:
                continue
            conn.execute(
                "UPDATE resources SET used_slots = ?, state = ?, "
                "version = version + 1, updated_at = ? WHERE pool = ? AND id = ?",
                (
                    used,
                    _repaired_resource_state(resource, used),
                    time.time(),
                    pool,
                    rid,
                ),
            )
            repaired += 1
        conn.execute("DELETE FROM consumer_counters WHERE pool = ?", (pool,))
        conn.execute("DELETE FROM mutex_holdings WHERE pool = ?", (pool,))
        for consumer, count in counters.items():
            conn.execute(
                "INSERT INTO consumer_counters "
                "(pool, consumer, active_count, version, updated_at) "
                "VALUES (?, ?, ?, 1, ?)",
                (pool, consumer, count, time.time()),
            )
        for (consumer, group), (rid, token) in mutexes.items():
            conn.execute(
                "INSERT INTO mutex_holdings "
                "(pool, consumer, mutex_group, rid, token, fence) "
                "VALUES (?, ?, ?, ?, ?, 0)",
                (pool, consumer, group, rid, token),
            )
        return repaired

    def _list_holdings_sync(
        self,
        pool: str,
        statuses: tuple[HoldingStatus, ...] | None,
        limit: int | None,
    ) -> list[HoldingView]:
        params: list[Any] = [pool]
        sql = "SELECT * FROM consumer_holdings WHERE pool = ?"
        if statuses is not None:
            if not statuses:
                return []
            placeholders = ", ".join("?" for _ in statuses)
            sql += f" AND status IN ({placeholders})"
            params.extend(statuses)
        sql += " ORDER BY started_at, token"
        if limit is not None:
            sql += " LIMIT ?"
            params.append(limit)
        rows = self._storage._conn.execute(sql, params).fetchall()
        return [_holding_view(row) for row in rows]

    async def list_holdings(
        self,
        pool: str,
        *,
        statuses: Iterable[HoldingStatus] | None = None,
        limit: int | None = 1000,
    ) -> list[HoldingView]:
        if limit is not None and limit <= 0:
            return []
        normalized = tuple(statuses) if statuses is not None else None
        return await self._run(self._list_holdings_sync, pool, normalized, limit)

    def _list_affinity_stats_sync(
        self, pool: str, affinity_key: str, limit: int
    ) -> list[AffinityStatView]:
        rows = self._storage._conn.execute(
            "SELECT * FROM affinity_stats WHERE pool = ? AND affinity_key = ? "
            "ORDER BY score DESC, rid LIMIT ?",
            (pool, affinity_key, limit),
        ).fetchall()
        return [_affinity_view(row) for row in rows]

    async def list_affinity_stats(
        self, pool: str, affinity_key: str, *, limit: int = 64
    ) -> list[AffinityStatView]:
        if limit <= 0:
            return []
        return await self._run(
            self._list_affinity_stats_sync, pool, affinity_key, limit
        )

    def _renew_holding_sync(
        self,
        pool: str,
        token: str,
        *,
        expires_at: float,
        heartbeat_at: float,
        used: int,
        owner_generation: int,
        now: float,
    ) -> bool:
        cursor = self._storage._conn.execute(
            """
            UPDATE consumer_holdings
            SET expires_at = ?, heartbeat_at = ?, used = ?
            WHERE pool = ? AND token = ? AND owner_generation = ?
              AND status = 'active' AND used <= ? AND expires_at <= ?
            """,
            (expires_at, heartbeat_at, used, pool, token, owner_generation, used, expires_at),
        )
        return bool(cursor.rowcount == 1)

    async def renew_holding(
        self,
        pool: str,
        token: str,
        *,
        expires_at: float,
        heartbeat_at: float,
        used: int,
        owner_generation: int,
        now: float,
    ) -> bool:
        return await self._run(
            self._renew_holding_sync,
            pool,
            token,
            expires_at=expires_at,
            heartbeat_at=heartbeat_at,
            used=used,
            owner_generation=owner_generation,
            now=now,
        )

    def _commit_release_sync(
        self,
        pool: str,
        token: str,
        *,
        status: HoldingStatus,
        outcome: str,
        used: int,
        released_at: float,
        intent_id: str,
        owner_id: str,
        owner_generation: int,
        kind: str,
        now: float,
    ) -> dict[str, Any]:
        if status not in ("released", "revoked", "expired"):
            raise ValueError("release status must be released, revoked or expired")
        conn = self._storage._conn
        intent_row = conn.execute(
            "SELECT * FROM operation_intents WHERE id = ?", (intent_id,)
        ).fetchone()
        invalid = _validate_release_intent(
            intent_row, token, owner_id, owner_generation
        )
        if invalid is not None:
            return _release_failure(invalid)
        holding_row = conn.execute(
            "SELECT * FROM consumer_holdings WHERE pool = ? AND token = ?",
            (pool, token),
        ).fetchone()
        if holding_row is None:
            return _release_failure("holding_not_found")
        holding = _holding_view(holding_row)
        loaded_resource = self._resource_sync(pool, holding["rid"])
        resource = loaded_resource[0] if loaded_resource is not None else None
        allocation_seq = loaded_resource[1] if loaded_resource is not None else 0
        if holding["status"] in _TERMINAL_HOLDINGS:
            conn.execute(
                """
                UPDATE operation_intents
                SET status = 'succeeded', updated_at = ?, finished_at = ?
                WHERE id = ?
                """,
                (now, now, intent_id),
            )
            return {
                "ok": True,
                "reason": "already_terminal",
                "already_terminal": True,
                "holding": holding,
                "resource": resource,
                "event": None,
            }
        if holding["status"] not in ("prepared", "active", "releasing"):
            return _release_failure("holding_not_releasable")
        if used < holding["used"]:
            return _release_failure("used_regression")

        reason: str | None = None
        resource_returned = False
        if resource is None:
            reason = "resource_not_found"
        else:
            expected_version = resource.version
            resource_returned, reason = _apply_release(
                resource, holding, allocation_seq, now
            )
            if resource_returned and not self._write_resource_sync(
                pool,
                resource,
                expected_version=expected_version,
                allocation_seq=allocation_seq,
                now=now,
            ):
                return _release_failure("version_conflict")

        if holding["consumer"] is not None:
            conn.execute(
                """
                UPDATE consumer_counters
                SET active_count = active_count - 1, version = version + 1,
                    updated_at = ?
                WHERE pool = ? AND consumer = ? AND active_count > 0
                """,
                (now, pool, holding["consumer"]),
            )
            conn.execute(
                """
                DELETE FROM mutex_holdings
                WHERE pool = ? AND consumer = ? AND token = ? AND fence = ?
                """,
                (pool, holding["consumer"], token, holding["resource_fence"]),
            )
        conn.execute(
            """
            INSERT INTO usage_facts (
                id, pool, token, kind, rid, consumer, target, outcome, used,
                slots, started_at, released_at, duration_ms, intent_id,
                rolled_up_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)
            ON CONFLICT(pool, token) DO NOTHING
            """,
            (
                str(uuid.uuid5(uuid.NAMESPACE_URL, f"purser:{pool}:{token}")),
                pool,
                token,
                kind,
                holding["rid"],
                holding["consumer"],
                holding["target"],
                outcome,
                used,
                holding["slots"],
                holding["started_at"],
                released_at,
                max(0, int((released_at - holding["started_at"]) * 1000)),
                intent_id,
            ),
        )
        aggregate_version = resource.version if resource is not None else 0
        event = self._insert_event_sync(
            pool,
            f"lease_{status}",
            holding["rid"],
            intent_id,
            aggregate_version,
            {
                "token": token,
                "rid": holding["rid"],
                "consumer": holding["consumer"],
                "status": status,
                "outcome": outcome,
                "used": used,
                "slots": holding["slots"],
                "fence": holding["resource_fence"],
                "resource_returned": resource_returned,
            },
            holding["trace_id"],
            now,
        )
        conn.execute(
            """
            UPDATE consumer_holdings
            SET status = ?, outcome = ?, used = ?, released_at = ?
            WHERE pool = ? AND token = ?
            """,
            (status, outcome, used, released_at, pool, token),
        )
        conn.execute(
            """
            UPDATE operation_intents
            SET status = 'succeeded', result_json = ?, updated_at = ?, finished_at = ?
            WHERE id = ? AND owner_id = ? AND owner_generation = ?
            """,
            (
                json.dumps(
                    {
                        "token": token,
                        "status": status,
                        "outcome": outcome,
                        "used": used,
                    },
                    sort_keys=True,
                ),
                now,
                now,
                intent_id,
                owner_id,
                owner_generation,
            ),
        )
        conn.execute(
            """
            UPDATE operation_intents
            SET status = 'succeeded', updated_at = ?, finished_at = ?
            WHERE id = ? AND operation = 'acquire'
              AND status IN ('prepared', 'db_committed', 'coord_confirmed', 'dispatched')
            """,
            (now, now, holding["intent_id"]),
        )
        released = self._get_holding_sync(pool, token)
        assert released is not None
        return {
            "ok": True,
            "reason": reason or "released",
            "already_terminal": False,
            "holding": released,
            "resource": resource,
            "event": event,
        }

    async def commit_release(
        self,
        pool: str,
        token: str,
        *,
        status: HoldingStatus,
        outcome: str,
        used: int,
        released_at: float,
        intent_id: str,
        owner_id: str,
        owner_generation: int,
        kind: str,
        now: float,
    ) -> dict[str, Any]:
        return await self._run(
            self._commit_release_sync,
            pool,
            token,
            status=status,
            outcome=outcome,
            used=used,
            released_at=released_at,
            intent_id=intent_id,
            owner_id=owner_id,
            owner_generation=owner_generation,
            kind=kind,
            now=now,
        )

    def _pending_intents_sync(
        self, pool: str | None, limit: int
    ) -> list[IntentView]:
        placeholders = ", ".join("?" for _ in _PENDING)
        params: list[Any] = list(_PENDING)
        sql = (
            "SELECT * FROM operation_intents "
            f"WHERE status IN ({placeholders})"
        )
        if pool is not None:
            sql += " AND pool = ?"
            params.append(pool)
        sql += " ORDER BY next_attempt_at, created_at, id LIMIT ?"
        params.append(limit)
        rows = self._storage._conn.execute(sql, params).fetchall()
        return [_intent_view(row) for row in rows]

    async def pending_intents(
        self, pool: str | None = None, limit: int = 100
    ) -> list[IntentView]:
        if limit <= 0:
            return []
        return await self._run(self._pending_intents_sync, pool, limit)

    def _list_events_sync(
        self,
        pool: str,
        after_seq: int,
        limit: int,
        event_type: str | None,
        rid: str | None,
    ) -> dict[str, Any]:
        conn = self._storage._conn
        bounds = conn.execute(
            "SELECT MIN(seq), MAX(seq) FROM pool_events WHERE pool = ?", (pool,)
        ).fetchone()
        clauses = ["pool = ?", "seq > ?"]
        params: list[Any] = [pool, after_seq]
        if event_type is not None:
            clauses.append("type = ?")
            params.append(event_type)
        if rid is not None:
            clauses.append("rid = ?")
            params.append(rid)
        sql = (
            "SELECT * FROM pool_events WHERE "
            + " AND ".join(clauses)
            + " ORDER BY seq LIMIT ?"
        )
        params.append(max(0, limit))
        rows = conn.execute(sql, params).fetchall()
        events = [_event_view(row, decode_data=True) for row in rows]
        cursor = max(after_seq, int(rows[-1]["seq"])) if rows else after_seq
        return {
            "events": events,
            "cursor": cursor,
            "oldest_seq": int(bounds[0]) if bounds[0] is not None else 0,
            "latest_seq": int(bounds[1]) if bounds[1] is not None else 0,
        }

    async def list_events(
        self,
        pool: str,
        after_seq: int = 0,
        limit: int = 200,
        type: str | None = None,
        rid: str | None = None,
    ) -> dict[str, Any]:
        return await self._run(
            self._list_events_sync, pool, after_seq, limit, type, rid
        )


class MySqlUnitOfWork:
    """MySQL control transactions using InnoDB row locks."""

    def __init__(self, storage: MySqlStorage) -> None:
        self._storage = storage

    async def _run(self, fn: Callable[..., Awaitable[_T]], *args: Any) -> _T:
        async with self._storage._lock:
            await self._storage._ensure_conn()
            async with self._storage._transaction():
                return await fn(*args)

    async def _get_intent(
        self, intent_id: str, *, lock: bool = False
    ) -> IntentView | None:
        suffix = " FOR UPDATE" if lock else ""
        async with self._storage._conn.cursor(self._storage._dict_cursor()) as cur:
            await cur.execute(
                "SELECT * FROM operation_intents WHERE id = %s" + suffix,
                (intent_id,),
            )
            row = await cur.fetchone()
        return _intent_view(row) if row is not None else None

    async def ensure_intent(
        self,
        pool: str,
        operation: OperationKind,
        idem_key: str,
        request_hash: str,
        request_json: str,
        owner_id: str,
        now: float,
        lease_until: float,
    ) -> IntentView:
        async def run() -> IntentView:
            async with self._storage._conn.cursor() as cur:
                await cur.execute(
                    """
                    INSERT INTO operation_intents (
                        id, pool, operation, idem_key, request_hash, request_json,
                        result_json, status, expected_version, fence, owner_id,
                        owner_generation, lease_until, attempts, next_attempt_at,
                        error, created_at, updated_at, finished_at
                    ) VALUES (%s, %s, %s, %s, %s, %s, NULL, 'prepared', NULL, 0,
                              %s, 0, %s, 0, %s, NULL, %s, %s, NULL)
                    ON DUPLICATE KEY UPDATE id = operation_intents.id
                    """,
                    (
                        str(uuid.uuid4()),
                        pool,
                        operation,
                        idem_key,
                        request_hash,
                        request_json,
                        owner_id,
                        lease_until,
                        now,
                        now,
                        now,
                    ),
                )
            intent = await self._get_intent_by_idem(pool, operation, idem_key, lock=True)
            assert intent is not None
            if intent["request_hash"] != request_hash:
                raise IntentConflict(
                    f"intent {intent['id']!r} already uses a different request hash"
                )
            return intent

        return await self._run(run)

    async def enable_control_plane(
        self,
        pool: str,
        *,
        legacy_leases: Iterable[Mapping[str, Any]] | None = None,
    ) -> int:
        leases = tuple(legacy_leases) if legacy_leases is not None else None
        async def run() -> int:
            async with self._storage._conn.cursor(
                self._storage._dict_cursor()
            ) as cur:
                await cur.execute(
                    "SELECT protocol_version FROM pool_bindings "
                    "WHERE pool = %s FOR UPDATE",
                    (pool,),
                )
                row = await cur.fetchone()
            if row is None:
                raise BadConfig(f"pool {pool!r} is not bound")
            version = int(row["protocol_version"] or 1)
            if version >= CONTROL_PROTOCOL_VERSION:
                return version
            async with self._storage._conn.cursor(
                self._storage._dict_cursor()
            ) as cur:
                await cur.execute(
                    "SELECT id, mutex_group, used_slots FROM resources "
                    "WHERE pool = %s FOR UPDATE",
                    (pool,),
                )
                resource_rows = await cur.fetchall()
            resources = {str(item["id"]): item for item in resource_rows}
            used_slots = {
                rid: int(item["used_slots"]) for rid, item in resources.items()
            }
            async with self._storage._conn.cursor() as cur:
                await cur.execute(
                    "SELECT COALESCE(SUM(slots), 0) FROM consumer_holdings "
                    "WHERE pool = %s AND status IN "
                    "('prepared', 'active', 'releasing') FOR UPDATE",
                    (pool,),
                )
                durable_slots = (await cur.fetchone())[0]
                await cur.execute(
                    "SELECT COUNT(*) FROM operation_intents WHERE pool = %s "
                    "AND status IN ('prepared', 'db_committed', "
                    "'coord_confirmed', 'dispatched', 'compensating') FOR UPDATE",
                    (pool,),
                )
                pending = (await cur.fetchone())[0]
            if int(durable_slots) or int(pending):
                raise BadConfig(
                    f"pool {pool!r} must be drained before enabling control-plane v2"
                )
            if leases is None:
                if any(used_slots.values()):
                    raise BadConfig(
                        f"pool {pool!r} must be drained before enabling control-plane v2"
                    )
            else:
                holdings = _legacy_holdings(
                    pool, leases, resources, used_slots
                )
                async with self._storage._conn.cursor() as cur:
                    await cur.executemany(
                        "INSERT INTO consumer_holdings (pool, rid, token, consumer, "
                        "slots, status, started_at, expires_at, heartbeat_at, priority, "
                        "use_limit, used, target, trace_id, intent_id, resource_fence, "
                        "owner_generation, outcome, released_at, "
                        "lease_snapshot_ciphertext) VALUES "
                        "(" + ",".join("%s" for _ in range(20)) + ")",
                        holdings,
                    )
                    consumers: dict[str, int] = {}
                    for holding in holdings:
                        if holding[3] is not None:
                            consumer = str(holding[3])
                            consumers[consumer] = consumers.get(consumer, 0) + 1
                            mutex_group = resources[str(holding[1])].get("mutex_group")
                            if mutex_group is not None:
                                await cur.execute(
                                    "INSERT INTO mutex_holdings "
                                    "(pool, consumer, mutex_group, rid, token, fence) "
                                    "VALUES (%s, %s, %s, %s, %s, %s)",
                                    (
                                        pool,
                                        holding[3],
                                        mutex_group,
                                        holding[1],
                                        holding[2],
                                        0,
                                    ),
                                )
                    for consumer, count in consumers.items():
                        await cur.execute(
                            "INSERT INTO consumer_counters "
                            "(pool, consumer, active_count, version, updated_at) "
                            "VALUES (%s, %s, %s, 0, %s) "
                            "ON DUPLICATE KEY UPDATE active_count = VALUES(active_count), "
                            "version = consumer_counters.version + 1, "
                            "updated_at = VALUES(updated_at)",
                            (pool, consumer, count, time.time()),
                        )
            async with self._storage._conn.cursor() as cur:
                await cur.execute(
                    "UPDATE pool_bindings SET protocol_version = %s "
                    "WHERE pool = %s AND protocol_version < %s",
                    (CONTROL_PROTOCOL_VERSION, pool, CONTROL_PROTOCOL_VERSION),
                )
            return CONTROL_PROTOCOL_VERSION

        return await self._run(run)

    async def _get_intent_by_idem(
        self,
        pool: str,
        operation: OperationKind,
        idem_key: str,
        *,
        lock: bool = False,
    ) -> IntentView | None:
        suffix = " FOR UPDATE" if lock else ""
        async with self._storage._conn.cursor(self._storage._dict_cursor()) as cur:
            await cur.execute(
                "SELECT * FROM operation_intents "
                "WHERE pool = %s AND operation = %s AND idem_key = %s" + suffix,
                (pool, operation, idem_key),
            )
            row = await cur.fetchone()
        return _intent_view(row) if row is not None else None

    async def get_intent(self, intent_id: str) -> IntentView | None:
        return await self._run(self._get_intent, intent_id)

    async def get_intent_by_idem(
        self, pool: str, operation: OperationKind, idem_key: str
    ) -> IntentView | None:
        async def run() -> IntentView | None:
            return await self._get_intent_by_idem(pool, operation, idem_key)

        return await self._run(run)

    async def claim_intent(
        self, intent_id: str, owner_id: str, now: float, lease_until: float
    ) -> IntentView | None:
        async def run() -> IntentView | None:
            intent = await self._get_intent(intent_id, lock=True)
            if intent is None or intent["status"] not in _PENDING:
                return None
            if intent["owner_id"] != owner_id and intent["lease_until"] > now:
                return None
            async with self._storage._conn.cursor() as cur:
                await cur.execute(
                    """
                    UPDATE operation_intents
                    SET owner_id = %s, owner_generation = owner_generation + 1,
                        attempts = attempts + 1, lease_until = %s,
                        next_attempt_at = %s, updated_at = %s
                    WHERE id = %s AND owner_generation = %s
                      AND (owner_id = %s OR lease_until <= %s)
                    """,
                    (
                        owner_id,
                        lease_until,
                        now,
                        now,
                        intent_id,
                        intent["owner_generation"],
                        owner_id,
                        now,
                    ),
                )
                if cur.rowcount != 1:
                    return None
            return await self._get_intent(intent_id)

        return await self._run(run)

    async def set_intent_status(
        self,
        intent_id: str,
        status: IntentStatus,
        owner_id: str,
        owner_generation: int,
        *,
        result_json: str | None = None,
        error: str | None = None,
        finished: bool = False,
        now: float,
    ) -> bool:
        async def run() -> bool:
            intent = await self._get_intent(intent_id, lock=True)
            if (
                intent is None
                or intent["owner_id"] != owner_id
                or intent["owner_generation"] != owner_generation
            ):
                return False
            assignments = ["status = %s", "updated_at = %s"]
            params: list[Any] = [status, now]
            if result_json is not None:
                assignments.append("result_json = %s")
                params.append(result_json)
            if error is not None:
                assignments.append("error = %s")
                params.append(error)
            if finished:
                assignments.append("finished_at = %s")
                params.append(now)
            async with self._storage._conn.cursor() as cur:
                await cur.execute(
                    f"UPDATE operation_intents SET {', '.join(assignments)} "
                    "WHERE id = %s AND owner_id = %s AND owner_generation = %s",
                    (*params, intent_id, owner_id, owner_generation),
                )
            return True

        return await self._run(run)

    async def abort_intent(
        self, intent_id: str, owner_id: str, owner_generation: int, now: float
    ) -> bool:
        async def run() -> bool:
            async with self._storage._conn.cursor() as cur:
                await cur.execute(
                    """
                    UPDATE operation_intents
                    SET status = 'aborted', updated_at = %s, finished_at = %s
                    WHERE id = %s AND owner_id = %s AND owner_generation = %s
                      AND status = 'prepared'
                      AND NOT EXISTS (
                          SELECT 1 FROM consumer_holdings WHERE intent_id = %s
                      )
                    """,
                    (now, now, intent_id, owner_id, owner_generation, intent_id),
                )
                return bool(cur.rowcount == 1)

        return await self._run(run)

    async def _get_holding(
        self, pool: str, token: str, *, lock: bool = False
    ) -> HoldingView | None:
        suffix = " FOR UPDATE" if lock else ""
        async with self._storage._conn.cursor(self._storage._dict_cursor()) as cur:
            await cur.execute(
                "SELECT * FROM consumer_holdings WHERE pool = %s AND token = %s"
                + suffix,
                (pool, token),
            )
            row = await cur.fetchone()
        return _holding_view(row) if row is not None else None

    async def get_holding(self, pool: str, token: str) -> HoldingView | None:
        return await self._run(self._get_holding, pool, token)

    async def _get_resource(
        self, pool: str, rid: str, *, lock: bool = False
    ) -> tuple[Resource, int] | None:
        suffix = " FOR UPDATE" if lock else ""
        async with self._storage._conn.cursor(self._storage._dict_cursor()) as cur:
            await cur.execute(
                "SELECT * FROM resources WHERE pool = %s AND id = %s" + suffix,
                (pool, rid),
            )
            row = await cur.fetchone()
        if row is None:
            return None
        return self._storage._deserialize(row), int(row["allocation_seq"])

    async def _write_resource(
        self,
        pool: str,
        resource: Resource,
        *,
        expected_version: int,
        allocation_seq: int,
        now: float,
    ) -> bool:
        assignments = ", ".join(f"{column} = %s" for column in STORAGE_COLUMNS)
        async with self._storage._conn.cursor() as cur:
            await cur.execute(
                f"UPDATE resources SET {assignments}, allocation_seq = %s, "
                "version = version + 1 WHERE pool = %s AND id = %s AND version = %s",
                (
                    *_resource_values(self._storage, resource, now),
                    allocation_seq,
                    pool,
                    resource.id,
                    expected_version,
                ),
            )
            if cur.rowcount != 1:
                return False
        resource.version = expected_version + 1
        return True

    async def _insert_event(
        self,
        pool: str,
        event_type: str,
        rid: str | None,
        intent_id: str | None,
        aggregate_version: int,
        data: dict[str, Any],
        trace_id: str | None,
        now: float,
    ) -> dict[str, Any]:
        async with self._storage._conn.cursor() as cur:
            await cur.execute(
                """
                INSERT INTO pool_events (
                    event_id, pool, type, rid, intent_id, aggregate_version,
                    data, trace_id, created_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    str(uuid.uuid4()),
                    pool,
                    event_type,
                    rid,
                    intent_id,
                    aggregate_version,
                    json.dumps(data, sort_keys=True),
                    trace_id,
                    now,
                ),
            )
            seq = cur.lastrowid
        async with self._storage._conn.cursor(self._storage._dict_cursor()) as cur:
            await cur.execute("SELECT * FROM pool_events WHERE seq = %s", (seq,))
            row = await cur.fetchone()
        assert row is not None
        return _event_view(row)

    async def commit_acquire(
        self,
        intent_id: str,
        *,
        token: str,
        rid: str,
        consumer: str | None,
        slots: int,
        started_at: float,
        expires_at: float,
        heartbeat_at: float,
        priority: int,
        use_limit: int | None,
        target: str | None,
        trace_id: str | None,
        affinity_key: str | None,
        consumer_limit: int | None,
        allow_duplicate: bool = False,
        expected_version: int,
        now: float,
        owner_id: str | None = None,
        owner_generation: int | None = None,
    ) -> dict[str, Any]:
        async def run() -> dict[str, Any]:
            intent = await self._get_intent(intent_id, lock=True)
            if intent is None:
                return _acquire_failure("intent_not_found")
            if intent["operation"] != "acquire":
                return _acquire_failure("intent_operation")
            if owner_id is not None or owner_generation is not None:
                if (
                    intent["owner_id"] != owner_id
                    or intent["owner_generation"] != owner_generation
                ):
                    return _acquire_failure("stale_owner")
            pool = intent["pool"]
            holding = await self._get_holding(pool, token, lock=True)
            if holding is not None:
                if holding["intent_id"] != intent_id or holding["rid"] != rid:
                    return _acquire_failure("token_conflict")
                if intent["status"] not in (
                    "db_committed",
                    "coord_confirmed",
                    "dispatched",
                ):
                    return _acquire_failure("intent_not_prepared")
                loaded_resource = await self._get_resource(pool, rid)
                resource = (
                    loaded_resource[0] if loaded_resource is not None else None
                )
                return {
                    "ok": True,
                    "reason": "already_committed",
                    "resource": resource,
                    "holding": holding,
                    "event": None,
                }
            if intent["status"] != "prepared":
                return _acquire_failure("intent_not_prepared")
            if intent["lease_until"] <= now:
                return _acquire_failure("intent_expired")

            # The mutex group belongs to the resource.  This consistent read is
            # only a lock hint; the authoritative row is locked below and the
            # mutex key is rechecked there.
            mutex_hint: str | None = None
            async with self._storage._conn.cursor(self._storage._dict_cursor()) as cur:
                await cur.execute(
                    "SELECT mutex_group FROM resources WHERE pool = %s AND id = %s",
                    (pool, rid),
                )
                hint_row = await cur.fetchone()
                if hint_row is not None:
                    mutex_hint = hint_row["mutex_group"]

            if consumer is not None:
                async with self._storage._conn.cursor(self._storage._dict_cursor()) as cur:
                    await cur.execute(
                        "SELECT * FROM consumer_counters "
                        "WHERE pool = %s AND consumer = %s FOR UPDATE",
                        (pool, consumer),
                    )
                    counter = await cur.fetchone()
                active_count = int(counter["active_count"]) if counter else 0
                if not allow_duplicate:
                    async with self._storage._conn.cursor() as cur:
                        await cur.execute(
                            "SELECT 1 FROM consumer_holdings WHERE pool = %s "
                            "AND consumer = %s AND rid = %s "
                            "AND status IN ('prepared', 'active', 'releasing') "
                            "LIMIT 1 FOR UPDATE",
                            (pool, consumer, rid),
                        )
                        if await cur.fetchone() is not None:
                            return _acquire_failure("duplicate_hold")
                if consumer_limit is not None and active_count + 1 > consumer_limit:
                    return _acquire_failure("consumer_limit")
                # Lock the consumer's mutex range before any resource row.  The
                # primary-key prefix gives InnoDB a stable next-key lock order
                # even when two resources use different mutex groups.
                async with self._storage._conn.cursor(self._storage._dict_cursor()) as cur:
                    await cur.execute(
                        "SELECT * FROM mutex_holdings "
                        "WHERE pool = %s AND consumer = %s FOR UPDATE",
                        (pool, consumer),
                    )
                    await cur.fetchall()
                if mutex_hint is not None:
                    async with self._storage._conn.cursor(self._storage._dict_cursor()) as cur:
                        await cur.execute(
                            "SELECT * FROM mutex_holdings WHERE pool = %s "
                            "AND consumer = %s AND mutex_group = %s FOR UPDATE",
                            (pool, consumer, mutex_hint),
                        )
                        if await cur.fetchone() is not None:
                            return _acquire_failure("mutex_conflict")

            loaded_resource = await self._get_resource(pool, rid, lock=True)
            if loaded_resource is None:
                return _acquire_failure("resource_not_found")
            resource, allocation_seq = loaded_resource
            mutex_group = resource.mutex_group
            if consumer is not None and mutex_group is not None:
                async with self._storage._conn.cursor(self._storage._dict_cursor()) as cur:
                    await cur.execute(
                        "SELECT * FROM mutex_holdings WHERE pool = %s "
                        "AND consumer = %s AND mutex_group = %s FOR UPDATE",
                        (pool, consumer, mutex_group),
                    )
                    if await cur.fetchone() is not None:
                        return _acquire_failure("mutex_conflict")
            if resource.state not in (ResourceState.IDLE, ResourceState.ACTIVE):
                return _acquire_failure("resource_state")
            if not resource.slots.can_acquire(slots):
                return _acquire_failure("slots_unavailable")
            if resource.version != expected_version:
                return _acquire_failure("version_conflict")

            fence = allocation_seq + 1
            if consumer is not None:
                async with self._storage._conn.cursor() as cur:
                    await cur.execute(
                        """
                        INSERT INTO consumer_counters (
                            pool, consumer, active_count, version, updated_at
                        ) VALUES (%s, %s, 0, 0, %s)
                        ON DUPLICATE KEY UPDATE pool = consumer_counters.pool
                        """,
                        (pool, consumer, now),
                    )
                    await cur.execute(
                        """
                        UPDATE consumer_counters
                        SET active_count = active_count + 1,
                            version = version + 1, updated_at = %s
                        WHERE pool = %s AND consumer = %s
                        """,
                        (now, pool, consumer),
                    )
                    if mutex_group is not None:
                        await cur.execute(
                            """
                            INSERT INTO mutex_holdings (
                                pool, consumer, mutex_group, rid, token, fence
                            ) VALUES (%s, %s, %s, %s, %s, %s)
                            """,
                            (pool, consumer, mutex_group, rid, token, fence),
                        )
            _apply_acquire(resource, slots, now)
            if not await self._write_resource(
                pool,
                resource,
                expected_version=expected_version,
                allocation_seq=fence,
                now=now,
            ):
                return _acquire_failure("version_conflict")
            async with self._storage._conn.cursor() as cur:
                await cur.execute(
                    """
                    INSERT INTO consumer_holdings (
                        pool, rid, token, consumer, slots, status, started_at,
                        expires_at, heartbeat_at, priority, use_limit, used,
                        target, trace_id, intent_id, resource_fence,
                        owner_generation, outcome, released_at,
                        lease_snapshot_ciphertext
                    ) VALUES (%s, %s, %s, %s, %s, 'prepared', %s, %s, %s, %s,
                              %s, 0, %s, %s, %s, %s, %s, NULL, NULL, NULL)
                    """,
                    (
                        pool,
                        rid,
                        token,
                        consumer,
                        slots,
                        started_at,
                        expires_at,
                        heartbeat_at,
                        priority,
                        use_limit,
                        target,
                        trace_id,
                        intent_id,
                        fence,
                        intent["owner_generation"],
                    ),
                )
                if affinity_key is not None:
                    await cur.execute(
                        """
                        INSERT INTO affinity_stats (
                            pool, affinity_key, rid, score, last_used_at, version
                        ) VALUES (%s, %s, %s, 1, %s, 1)
                        ON DUPLICATE KEY UPDATE
                            score = affinity_stats.score + 1,
                            last_used_at = VALUES(last_used_at),
                            version = affinity_stats.version + 1
                        """,
                        (pool, affinity_key, rid, now),
                    )
            event = await self._insert_event(
                pool,
                "lease_prepared",
                rid,
                intent_id,
                resource.version,
                {
                    "token": token,
                    "rid": rid,
                    "consumer": consumer,
                    "slots": slots,
                    "fence": fence,
                    "status": "prepared",
                },
                trace_id,
                now,
            )
            async with self._storage._conn.cursor() as cur:
                await cur.execute(
                    """
                    UPDATE operation_intents
                    SET status = 'db_committed', expected_version = %s,
                        fence = %s, result_json = %s, updated_at = %s
                    WHERE id = %s AND status = 'prepared'
                    """,
                    (
                        expected_version,
                        fence,
                        json.dumps({"token": token, "rid": rid, "fence": fence}),
                        now,
                        intent_id,
                    ),
                )
            holding = await self._get_holding(pool, token)
            assert holding is not None
            return {
                "ok": True,
                "reason": "committed",
                "resource": resource,
                "holding": holding,
                "event": event,
            }

        return await self._run(run)

    async def activate_holding(
        self,
        pool: str,
        token: str,
        intent_id: str,
        owner_generation: int,
        now: float,
    ) -> bool:
        async def run() -> bool:
            async with self._storage._conn.cursor() as cur:
                await cur.execute(
                    """
                    UPDATE consumer_holdings
                    SET status = 'active', heartbeat_at = %s
                    WHERE pool = %s AND token = %s AND intent_id = %s
                      AND owner_generation = %s AND status IN ('prepared', 'active')
                    """,
                    (now, pool, token, intent_id, owner_generation),
                )
                return bool(cur.rowcount == 1)

        return await self._run(run)

    async def repair_accounting(self, pool: str) -> int:
        async def run() -> int:
            async with self._storage._conn.cursor() as cur:
                await cur.execute(
                    "SELECT * FROM consumer_counters WHERE pool = %s FOR UPDATE",
                    (pool,),
                )
                await cur.fetchall()
                await cur.execute(
                    "SELECT * FROM mutex_holdings WHERE pool = %s FOR UPDATE",
                    (pool,),
                )
                await cur.fetchall()
            async with self._storage._conn.cursor(
                self._storage._dict_cursor()
            ) as cur:
                await cur.execute(
                    "SELECT * FROM resources WHERE pool = %s FOR UPDATE", (pool,)
                )
                resources = await cur.fetchall()
                await cur.execute(
                    "SELECT * FROM consumer_holdings WHERE pool = %s AND status IN "
                    "('prepared', 'active', 'releasing')",
                    (pool,),
                )
                holdings = await cur.fetchall()
            slots, counters, mutexes = _expected_accounting(resources, holdings)
            repaired = 0
            async with self._storage._conn.cursor() as cur:
                for resource in resources:
                    rid = str(resource["id"])
                    used = slots[rid]
                    if int(resource["used_slots"]) == used:
                        continue
                    await cur.execute(
                        "UPDATE resources SET used_slots = %s, state = %s, "
                        "version = version + 1, updated_at = %s "
                        "WHERE pool = %s AND id = %s",
                        (
                            used,
                            _repaired_resource_state(resource, used),
                            time.time(),
                            pool,
                            rid,
                        ),
                    )
                    repaired += 1
                await cur.execute(
                    "DELETE FROM consumer_counters WHERE pool = %s", (pool,)
                )
                await cur.execute(
                    "DELETE FROM mutex_holdings WHERE pool = %s", (pool,)
                )
                for consumer, count in counters.items():
                    await cur.execute(
                        "INSERT INTO consumer_counters "
                        "(pool, consumer, active_count, version, updated_at) "
                        "VALUES (%s, %s, %s, 1, %s)",
                        (pool, consumer, count, time.time()),
                    )
                for (consumer, group), (rid, token) in mutexes.items():
                    await cur.execute(
                        "INSERT INTO mutex_holdings "
                        "(pool, consumer, mutex_group, rid, token, fence) "
                        "VALUES (%s, %s, %s, %s, %s, 0)",
                        (pool, consumer, group, rid, token),
                    )
            return repaired

        return await self._run(run)

    async def list_holdings(
        self,
        pool: str,
        *,
        statuses: Iterable[HoldingStatus] | None = None,
        limit: int | None = 1000,
    ) -> list[HoldingView]:
        if limit is not None and limit <= 0:
            return []
        normalized = tuple(statuses) if statuses is not None else None

        async def run() -> list[HoldingView]:
            params: list[Any] = [pool]
            sql = "SELECT * FROM consumer_holdings WHERE pool = %s"
            if normalized is not None:
                if not normalized:
                    return []
                placeholders = ", ".join("%s" for _ in normalized)
                sql += f" AND status IN ({placeholders})"
                params.extend(normalized)
            sql += " ORDER BY started_at, token"
            if limit is not None:
                sql += " LIMIT %s"
                params.append(limit)
            async with self._storage._conn.cursor(self._storage._dict_cursor()) as cur:
                await cur.execute(sql, params)
                rows = await cur.fetchall()
            return [_holding_view(row) for row in rows]

        return await self._run(run)

    async def list_affinity_stats(
        self, pool: str, affinity_key: str, *, limit: int = 64
    ) -> list[AffinityStatView]:
        if limit <= 0:
            return []

        async def run() -> list[AffinityStatView]:
            async with self._storage._conn.cursor(self._storage._dict_cursor()) as cur:
                await cur.execute(
                    "SELECT * FROM affinity_stats WHERE pool = %s "
                    "AND affinity_key = %s ORDER BY score DESC, rid LIMIT %s",
                    (pool, affinity_key, limit),
                )
                rows = await cur.fetchall()
            return [_affinity_view(row) for row in rows]

        return await self._run(run)

    async def renew_holding(
        self,
        pool: str,
        token: str,
        *,
        expires_at: float,
        heartbeat_at: float,
        used: int,
        owner_generation: int,
        now: float,
    ) -> bool:
        async def run() -> bool:
            holding = await self._get_holding(pool, token, lock=True)
            if (
                holding is None
                or holding["status"] != "active"
                or holding["owner_generation"] != owner_generation
                or holding["used"] > used
                or holding["expires_at"] > expires_at
            ):
                return False
            async with self._storage._conn.cursor() as cur:
                await cur.execute(
                    """
                    UPDATE consumer_holdings
                    SET expires_at = %s, heartbeat_at = %s, used = %s
                    WHERE pool = %s AND token = %s AND owner_generation = %s
                      AND status = 'active' AND used <= %s AND expires_at <= %s
                    """,
                    (
                        expires_at,
                        heartbeat_at,
                        used,
                        pool,
                        token,
                        owner_generation,
                        used,
                        expires_at,
                    ),
                )
            return True

        return await self._run(run)

    async def commit_release(
        self,
        pool: str,
        token: str,
        *,
        status: HoldingStatus,
        outcome: str,
        used: int,
        released_at: float,
        intent_id: str,
        owner_id: str,
        owner_generation: int,
        kind: str,
        now: float,
    ) -> dict[str, Any]:
        if status not in ("released", "revoked", "expired"):
            raise ValueError("release status must be released, revoked or expired")

        async def run() -> dict[str, Any]:
            intent = await self._get_intent(intent_id, lock=True)
            invalid = _validate_release_intent(
                intent, token, owner_id, owner_generation
            )
            if invalid is not None:
                return _release_failure(invalid)
            holding = await self._get_holding(pool, token, lock=True)
            if holding is None:
                return _release_failure("holding_not_found")
            if holding["consumer"] is not None:
                async with self._storage._conn.cursor(self._storage._dict_cursor()) as cur:
                    await cur.execute(
                        "SELECT * FROM consumer_counters "
                        "WHERE pool = %s AND consumer = %s FOR UPDATE",
                        (pool, holding["consumer"]),
                    )
                    await cur.fetchone()
                    await cur.execute(
                        "SELECT * FROM mutex_holdings "
                        "WHERE pool = %s AND consumer = %s FOR UPDATE",
                        (pool, holding["consumer"]),
                    )
                    await cur.fetchall()
            loaded_resource = await self._get_resource(pool, holding["rid"], lock=True)
            resource = loaded_resource[0] if loaded_resource is not None else None
            allocation_seq = loaded_resource[1] if loaded_resource is not None else 0
            if holding["status"] in _TERMINAL_HOLDINGS:
                async with self._storage._conn.cursor() as cur:
                    await cur.execute(
                        """
                        UPDATE operation_intents
                        SET status = 'succeeded', updated_at = %s,
                            finished_at = %s WHERE id = %s
                        """,
                        (now, now, intent_id),
                    )
                return {
                    "ok": True,
                    "reason": "already_terminal",
                    "already_terminal": True,
                    "holding": holding,
                    "resource": resource,
                    "event": None,
                }
            if holding["status"] not in ("prepared", "active", "releasing"):
                return _release_failure("holding_not_releasable")
            if used < holding["used"]:
                return _release_failure("used_regression")

            reason: str | None = None
            resource_returned = False
            if resource is None:
                reason = "resource_not_found"
            else:
                expected_version = resource.version
                resource_returned, reason = _apply_release(
                    resource, holding, allocation_seq, now
                )
                if resource_returned and not await self._write_resource(
                    pool,
                    resource,
                    expected_version=expected_version,
                    allocation_seq=allocation_seq,
                    now=now,
                ):
                    return _release_failure("version_conflict")

            if holding["consumer"] is not None:
                async with self._storage._conn.cursor() as cur:
                    await cur.execute(
                        """
                        UPDATE consumer_counters
                        SET active_count = active_count - 1,
                            version = version + 1, updated_at = %s
                        WHERE pool = %s AND consumer = %s AND active_count > 0
                        """,
                        (now, pool, holding["consumer"]),
                    )
                    await cur.execute(
                        """
                        DELETE FROM mutex_holdings
                        WHERE pool = %s AND consumer = %s AND token = %s
                          AND fence = %s
                        """,
                        (pool, holding["consumer"], token, holding["resource_fence"]),
                    )
            async with self._storage._conn.cursor() as cur:
                await cur.execute(
                    """
                    INSERT INTO usage_facts (
                        id, pool, token, kind, rid, consumer, target, outcome,
                        used, slots, started_at, released_at, duration_ms,
                        intent_id, rolled_up_at
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                              %s, %s, %s, NULL)
                    ON DUPLICATE KEY UPDATE token = usage_facts.token
                    """,
                    (
                        str(uuid.uuid5(uuid.NAMESPACE_URL, f"purser:{pool}:{token}")),
                        pool,
                        token,
                        kind,
                        holding["rid"],
                        holding["consumer"],
                        holding["target"],
                        outcome,
                        used,
                        holding["slots"],
                        holding["started_at"],
                        released_at,
                        max(0, int((released_at - holding["started_at"]) * 1000)),
                        intent_id,
                    ),
                )
            event = await self._insert_event(
                pool,
                f"lease_{status}",
                holding["rid"],
                intent_id,
                resource.version if resource is not None else 0,
                {
                    "token": token,
                    "rid": holding["rid"],
                    "consumer": holding["consumer"],
                    "status": status,
                    "outcome": outcome,
                    "used": used,
                    "slots": holding["slots"],
                    "fence": holding["resource_fence"],
                    "resource_returned": resource_returned,
                },
                holding["trace_id"],
                now,
            )
            async with self._storage._conn.cursor() as cur:
                await cur.execute(
                    """
                    UPDATE consumer_holdings
                    SET status = %s, outcome = %s, used = %s, released_at = %s
                    WHERE pool = %s AND token = %s
                    """,
                    (status, outcome, used, released_at, pool, token),
                )
                await cur.execute(
                    """
                    UPDATE operation_intents
                    SET status = 'succeeded', result_json = %s,
                        updated_at = %s, finished_at = %s
                    WHERE id = %s AND owner_id = %s AND owner_generation = %s
                    """,
                    (
                        json.dumps(
                            {
                                "token": token,
                                "status": status,
                                "outcome": outcome,
                                "used": used,
                            },
                            sort_keys=True,
                        ),
                        now,
                        now,
                        intent_id,
                        owner_id,
                        owner_generation,
                    ),
                )
                await cur.execute(
                    """
                    UPDATE operation_intents
                    SET status = 'succeeded', updated_at = %s, finished_at = %s
                    WHERE id = %s AND operation = 'acquire'
                      AND status IN ('prepared', 'db_committed',
                                     'coord_confirmed', 'dispatched')
                    """,
                    (now, now, holding["intent_id"]),
                )
            released = await self._get_holding(pool, token)
            assert released is not None
            return {
                "ok": True,
                "reason": reason or "released",
                "already_terminal": False,
                "holding": released,
                "resource": resource,
                "event": event,
            }

        return await self._run(run)

    async def pending_intents(
        self, pool: str | None = None, limit: int = 100
    ) -> list[IntentView]:
        if limit <= 0:
            return []

        async def run() -> list[IntentView]:
            placeholders = ", ".join("%s" for _ in _PENDING)
            params: list[Any] = list(_PENDING)
            sql = (
                "SELECT * FROM operation_intents "
                f"WHERE status IN ({placeholders})"
            )
            if pool is not None:
                sql += " AND pool = %s"
                params.append(pool)
            sql += " ORDER BY next_attempt_at, created_at, id LIMIT %s"
            params.append(limit)
            async with self._storage._conn.cursor(self._storage._dict_cursor()) as cur:
                await cur.execute(sql, params)
                rows = await cur.fetchall()
            return [_intent_view(row) for row in rows]

        return await self._run(run)

    async def list_events(
        self,
        pool: str,
        after_seq: int = 0,
        limit: int = 200,
        type: str | None = None,
        rid: str | None = None,
    ) -> dict[str, Any]:
        async def run() -> dict[str, Any]:
            async with self._storage._conn.cursor(self._storage._dict_cursor()) as cur:
                await cur.execute(
                    "SELECT MIN(seq) AS oldest, MAX(seq) AS latest "
                    "FROM pool_events WHERE pool = %s",
                    (pool,),
                )
                bounds = await cur.fetchone()
            clauses = ["pool = %s", "seq > %s"]
            params: list[Any] = [pool, after_seq]
            if type is not None:
                clauses.append("type = %s")
                params.append(type)
            if rid is not None:
                clauses.append("rid = %s")
                params.append(rid)
            sql = (
                "SELECT * FROM pool_events WHERE "
                + " AND ".join(clauses)
                + " ORDER BY seq LIMIT %s"
            )
            params.append(max(0, limit))
            async with self._storage._conn.cursor(self._storage._dict_cursor()) as cur:
                await cur.execute(sql, params)
                rows = await cur.fetchall()
            events = [_event_view(row, decode_data=True) for row in rows]
            cursor = max(after_seq, int(rows[-1]["seq"])) if rows else after_seq
            return {
                "events": events,
                "cursor": cursor,
                "oldest_seq": int(bounds["oldest"]) if bounds["oldest"] else 0,
                "latest_seq": int(bounds["latest"]) if bounds["latest"] else 0,
            }

        return await self._run(run)
