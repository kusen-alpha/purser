"""Database-authoritative event replay and usage reporting for control v2.

The small SQL adapter keeps SQLite's ``BEGIN IMMEDIATE``/executor conventions
and MySQL's InnoDB transaction/DictCursor conventions in one place.  Redis is
only a wake hint; every answer is read from SQL in a single snapshot.
"""

from __future__ import annotations

import json
import logging
import time
import uuid
from collections import Counter
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import Any, Protocol, TypeVar, cast

from purser.backends.mysql import MySqlStorage
from purser.backends.sqlite import SqliteStorage
from purser.control.contracts import CONTROL_PROTOCOL_VERSION
from purser.core.events import EventCursorGap, EventWakeup
from purser.core.usage import (
    ROLLUP_GRAIN,
    usage_bucket_start,
    usage_group_key,
)

logger = logging.getLogger("purser.control.reporting")
_T = TypeVar("_T")
_ACTIVE_HOLDINGS = ("prepared", "active", "releasing")
_DIMENSIONS = ("consumer", "target", "pool", "kind")


class ControlTransaction(Protocol):
    @property
    def mysql(self) -> bool: ...

    async def execute(self, sql: str, params: tuple[Any, ...] = ()) -> int: ...

    async def fetch_one(self, sql: str, params: tuple[Any, ...] = ()) -> Any: ...

    async def fetch_all(self, sql: str, params: tuple[Any, ...] = ()) -> list[Any]: ...


class _SqliteTransaction:
    mysql = False

    def __init__(self, storage: SqliteStorage) -> None:
        self._storage = storage
        self._cursor: Any = None

    async def execute(self, sql: str, params: tuple[Any, ...] = ()) -> int:
        def run() -> int:
            self._cursor = self._storage._conn.execute(sql, params)
            return int(self._cursor.rowcount)

        return cast(int, await self._storage._run_blocking(run))

    async def fetch_one(self, sql: str, params: tuple[Any, ...] = ()) -> Any:
        def run() -> Any:
            cursor = self._storage._conn.execute(sql, params)
            row = cursor.fetchone()
            self._cursor = cursor
            return dict(row) if row is not None else None

        return await self._storage._run_blocking(run)

    async def fetch_all(self, sql: str, params: tuple[Any, ...] = ()) -> list[Any]:
        def run() -> list[Any]:
            cursor = self._storage._conn.execute(sql, params)
            self._cursor = cursor
            return [dict(row) for row in cursor.fetchall()]

        return cast(list[Any], await self._storage._run_blocking(run))


class _MySqlTransaction:
    mysql = True

    def __init__(self, storage: MySqlStorage) -> None:
        self._storage = storage
        self._cursor: Any = None

    @asynccontextmanager
    async def _dict_cursor(self) -> AsyncIterator[Any]:
        async with self._storage._conn.cursor(
            self._storage._dict_cursor()
        ) as cursor:
            self._cursor = cursor
            yield cursor

    async def execute(self, sql: str, params: tuple[Any, ...] = ()) -> int:
        async with self._dict_cursor() as cursor:
            await cursor.execute(sql.replace("?", "%s"), params)
            return int(cursor.rowcount)

    async def fetch_one(self, sql: str, params: tuple[Any, ...] = ()) -> Any:
        async with self._dict_cursor() as cursor:
            await cursor.execute(sql.replace("?", "%s"), params)
            return await cursor.fetchone()

    async def fetch_all(self, sql: str, params: tuple[Any, ...] = ()) -> list[Any]:
        async with self._dict_cursor() as cursor:
            await cursor.execute(sql.replace("?", "%s"), params)
            return cast(list[Any], await cursor.fetchall())


class ControlSql:
    """Shared transactional SQL access for phase-5 read models and workers."""

    def __init__(self, storage: SqliteStorage | MySqlStorage) -> None:
        self.storage = storage

    @asynccontextmanager
    async def transaction(self, *, write: bool = False) -> AsyncIterator[
        ControlTransaction
    ]:
        if isinstance(self.storage, SqliteStorage):
            storage = self.storage

            def begin() -> None:
                storage._conn.execute("BEGIN IMMEDIATE" if write else "BEGIN")

            def finish(rollback: bool) -> None:
                if rollback:
                    storage._conn.rollback()
                else:
                    storage._conn.commit()

            async with storage._lock:
                await storage._run_blocking(begin)
                try:
                    yield _SqliteTransaction(storage)
                except BaseException:
                    await storage._run_blocking(finish, True)
                    raise
                else:
                    await storage._run_blocking(finish, False)
            return

        mysql_storage = self.storage
        async with mysql_storage._lock:
            await mysql_storage._ensure_conn()
            async with mysql_storage._transaction():
                yield _MySqlTransaction(mysql_storage)


async def control_plane_enabled(storage: Any, pool: str) -> bool:
    probe = getattr(storage, "control_pool_state", None)
    if not callable(probe):
        return False
    state = await probe(pool)
    return bool(state) and int(state.get("protocol_version", 1)) >= CONTROL_PROTOCOL_VERSION


class EventService:
    """Global cursor replay over the durable transactional outbox."""

    def __init__(
        self,
        storage: SqliteStorage | MySqlStorage,
        coordination: Any,
    ) -> None:
        self._sql = ControlSql(storage)
        self._wakeup = EventWakeup(coordination)

    @property
    def wakeup(self) -> EventWakeup:
        """Expose the post-commit publisher for the runtime wiring layer."""

        return self._wakeup

    @staticmethod
    def _event(row: Any) -> dict[str, Any]:
        data = row["data"]
        if isinstance(data, str):
            data = json.loads(data)
        created_at = float(row["created_at"])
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
            "created_at": created_at,
            # v1 consumers render ``ts``; keep that alias without losing the
            # durable event's canonical timestamp/ID.
            "ts": created_at,
        }

    async def latest_seq(self) -> int:
        """Return the committed global outbox cursor for post-commit wake hints."""

        async with self._sql.transaction() as tx:
            row = await tx.fetch_one("SELECT COALESCE(MAX(seq), 0) AS seq FROM pool_events")
        return int(row["seq"]) if row else 0

    async def history(
        self,
        pool: str,
        *,
        after_seq: int = 0,
        limit: int = 200,
        types: set[str] | None = None,
        rid: str | None = None,
    ) -> dict[str, Any]:
        if after_seq < 0:
            raise ValueError("after_seq must be >= 0")
        if limit < 1:
            raise ValueError("limit must be >= 1")
        async with self._sql.transaction() as tx:
            bounds = await tx.fetch_one(
                "SELECT MIN(seq) AS oldest, MAX(seq) AS latest FROM pool_events"
            )
            oldest = int(bounds["oldest"] or 0) if bounds else 0
            latest = int(bounds["latest"] or 0) if bounds else 0
            # Global sequences interleave pools.  Only the global retained
            # floor can prove that a cursor lost events; a per-pool MIN(seq)
            # would incorrectly reject cursors consumed by another pool.
            if after_seq > 0 and (latest == 0 or after_seq < oldest - 1):
                raise EventCursorGap(after_seq, oldest, latest)
            pool_bounds = await tx.fetch_one(
                "SELECT MIN(seq) AS oldest, MAX(seq) AS latest "
                "FROM pool_events WHERE pool = ?",
                (pool,),
            )
            clauses = ["pool = ?", "seq > ?"]
            params: list[Any] = [pool, after_seq]
            if types:
                clauses.append(f"type IN ({','.join('?' for _ in types)})")
                params.extend(sorted(types))
            if rid is not None:
                clauses.append("rid = ?")
                params.append(rid)
            params.append(limit)
            rows = await tx.fetch_all(
                "SELECT * FROM pool_events WHERE "
                + " AND ".join(clauses)
                + " ORDER BY seq LIMIT ?",
                tuple(params),
            )
            events = [self._event(row) for row in rows]
        # A short page has exhausted every matching event in this snapshot, so
        # advancing over later unrelated global sequences is safe.
        cursor = (
            int(events[-1]["seq"])
            if len(events) == limit
            else max(after_seq, latest)
        )
        return {
            "events": events,
            "cursor": cursor,
            "oldest_seq": oldest,
            "latest_seq": latest,
            "pool_oldest_seq": (
                int(pool_bounds["oldest"] or 0) if pool_bounds else 0
            ),
            "pool_latest_seq": (
                int(pool_bounds["latest"] or 0) if pool_bounds else 0
            ),
        }

    async def stream(
        self,
        pool: str,
        *,
        after_seq: int = 0,
        disconnected: Callable[[], Any],
    ) -> AsyncIterator[str]:
        last = after_seq
        while True:
            try:
                page = await self.history(pool, after_seq=last, limit=1000)
            except EventCursorGap as exc:
                yield (
                    "event: cursor_gap\n"
                    f"data: {json.dumps(exc.__dict__, separators=(',', ':'))}\n\n"
                )
                return
            for event in page["events"]:
                last = int(event["seq"])
                payload = json.dumps(event, ensure_ascii=False, separators=(",", ":"))
                yield f"id: {last}\ndata: {payload}\n\n"
            if not page["events"]:
                # Pub/Sub only shortens this bounded wait.  Missing, delayed or
                # duplicated wake hints never change replay correctness.
                await self._wakeup.wait(pool, timeout=0.5)
            last = max(last, int(page["cursor"]))
            if await disconnected():
                return


class ReportingService:
    """Exact retained-fact reports plus idempotent hourly rollups."""

    def __init__(self, storage: SqliteStorage | MySqlStorage) -> None:
        self._sql = ControlSql(storage)

    async def aggregate_usage(
        self,
        *,
        pool: str | None = None,
        limit: int = 10_000,
        now: float | None = None,
    ) -> dict[str, Any]:
        """Lock pending facts, UPSERT rollups and mark them in one transaction.

        Re-running after a crash is harmless: only rows still having
        ``rolled_up_at IS NULL`` are selected, and the conditional marker write
        gates the corresponding rollup increments.
        """

        if limit < 1:
            raise ValueError("limit must be >= 1")
        rolled_up_at = time.time() if now is None else now
        processed = 0
        async with self._sql.transaction(write=True) as tx:
            clauses = ["rolled_up_at IS NULL"]
            params: list[Any] = []
            if pool is not None:
                clauses.append("pool = ?")
                params.append(pool)
            lock = " FOR UPDATE" if tx.mysql else ""
            params.append(limit)
            facts = await tx.fetch_all(
                "SELECT * FROM usage_facts WHERE "
                + " AND ".join(clauses)
                + " ORDER BY released_at, id LIMIT ?"
                + lock,
                tuple(params),
            )
            for fact in facts:
                marked = await tx.execute(
                    "UPDATE usage_facts SET rolled_up_at = ? "
                    "WHERE id = ? AND rolled_up_at IS NULL",
                    (rolled_up_at, str(fact["id"])),
                )
                if marked != 1:
                    continue
                totals: dict[tuple[str, int], dict[str, Any]] = {}
                for dimension in _DIMENSIONS:
                    key = usage_group_key(
                        dimension,
                        consumer=fact["consumer"],
                        target=fact["target"],
                        pool=str(fact["pool"]),
                        kind=str(fact["kind"]),
                    )
                    totals[(dimension, usage_bucket_start(float(fact["released_at"])))] = {
                        "key": key,
                        "releases": 1,
                        "used": int(fact["used"]),
                        "slots": int(fact["slots"]),
                        "outcomes": Counter({str(fact["outcome"]): 1}),
                    }
                for (dimension, bucket), values in totals.items():
                    identity = (
                        ROLLUP_GRAIN,
                        bucket,
                        str(fact["pool"]),
                        str(fact["kind"]),
                        dimension,
                        str(values["key"]),
                    )
                    existing = await tx.fetch_one(
                        "SELECT * FROM usage_rollups WHERE grain = ? "
                        "AND bucket_start = ? AND pool = ? AND kind = ? "
                        "AND dimension = ? AND dimension_key = ?",
                        identity,
                    )
                    outcomes: Counter[str] = Counter(
                        json.loads(existing["outcomes_json"]) if existing else {}
                    )
                    outcomes.update(values["outcomes"])
                    releases = int(values["releases"]) + (
                        int(existing["releases"]) if existing else 0
                    )
                    used = int(values["used"]) + (int(existing["used"]) if existing else 0)
                    slots = int(values["slots"]) + (
                        int(existing["slots"]) if existing else 0
                    )
                    if tx.mysql:
                        await tx.execute(
                            "INSERT INTO usage_rollups "
                            "(grain, bucket_start, pool, kind, dimension, dimension_key, "
                            "releases, used, slots, outcomes_json, updated_at) "
                            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                            "ON DUPLICATE KEY UPDATE releases = VALUES(releases), "
                            "used = VALUES(used), slots = VALUES(slots), "
                            "outcomes_json = VALUES(outcomes_json), "
                            "updated_at = VALUES(updated_at)",
                            (*identity, releases, used, slots,
                             json.dumps(dict(outcomes), sort_keys=True), rolled_up_at),
                        )
                    else:
                        await tx.execute(
                            "INSERT INTO usage_rollups "
                            "(grain, bucket_start, pool, kind, dimension, dimension_key, "
                            "releases, used, slots, outcomes_json, updated_at) "
                            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                            "ON CONFLICT(grain, bucket_start, pool, kind, dimension, "
                            "dimension_key) DO UPDATE SET releases = excluded.releases, "
                            "used = excluded.used, slots = excluded.slots, "
                            "outcomes_json = excluded.outcomes_json, "
                            "updated_at = excluded.updated_at",
                            (*identity, releases, used, slots,
                             json.dumps(dict(outcomes), sort_keys=True), rolled_up_at),
                        )
                processed += 1
        return {"processed": processed, "rolled_up_at": rolled_up_at}

    async def _watermark(self, pools: list[str] | None) -> float | None:
        selected = list(dict.fromkeys(pools or []))
        if pools is not None and not selected:
            return None
        placeholders = ",".join("?" for _ in selected)
        scope = f" IN ({placeholders})" if selected else ""
        params = tuple(selected + selected)
        async with self._sql.transaction() as tx:
            row = await tx.fetch_one(
                "SELECT MAX(f.released_at) AS watermark FROM usage_facts f "
                "WHERE f.rolled_up_at IS NOT NULL"
                + (f" AND f.pool{scope}" if selected else "")
                + " AND NOT EXISTS (SELECT 1 FROM usage_facts p "
                "WHERE p.rolled_up_at IS NULL AND p.released_at <= f.released_at"
                + (f" AND p.pool{scope}" if selected else "")
                + ")",
                params,
            )
        return float(row["watermark"]) if row and row["watermark"] is not None else None

    async def report_usage(
        self,
        *,
        names: list[str],
        since: float | None = None,
        until: float | None = None,
        group_by: str = "consumer",
        pool: str | None = None,
        limit: int = 20,
    ) -> dict[str, Any]:
        if group_by not in _DIMENSIONS:
            raise ValueError("group_by must be consumer/target/pool/kind")
        if since is not None and until is not None and since > until:
            raise ValueError("since must be <= until")
        selected = [pool] if pool is not None else list(dict.fromkeys(names))
        if pool is not None and pool not in names:
            raise ValueError("pool must be included in names")
        # Reports are read-only.  The runtime worker owns rollup progress so a
        # REST request never performs a large write transaction or hides backlog.
        clauses: list[str] = []
        params: list[Any] = []
        if selected:
            placeholders = ",".join("?" for _ in selected)
            clauses.append(f"pool IN ({placeholders})")
            params.extend(selected)
        if since is not None:
            clauses.append("released_at >= ?")
            params.append(since)
        if until is not None:
            clauses.append("released_at <= ?")
            params.append(until)
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        scope_params: tuple[Any, ...] = ()
        if selected:
            placeholders = ",".join("?" for _ in selected)
            scope_params = tuple(selected)
        async with self._sql.transaction() as tx:
            facts = await tx.fetch_all(
                "SELECT * FROM usage_facts" + where + " ORDER BY released_at, id",
                tuple(params),
            )
            retained = await tx.fetch_one(
                "SELECT COUNT(*) AS n FROM usage_facts"
                + (" WHERE pool IN (" + ",".join("?" for _ in selected) + ")"
                   if selected else ""),
                scope_params,
            )
            holding_clauses = [
                f"status IN ({','.join('?' for _ in _ACTIVE_HOLDINGS)})"
            ]
            holding_params: list[Any] = list(_ACTIVE_HOLDINGS)
            if selected:
                placeholders = ",".join("?" for _ in selected)
                holding_clauses.append(f"h.pool IN ({placeholders})")
                holding_params.extend(selected)
            holdings = await tx.fetch_all(
                "SELECT h.*, COALESCE(r.kind, '(unknown)') AS kind "
                "FROM consumer_holdings h LEFT JOIN resources r "
                "ON r.pool = h.pool AND r.id = h.rid WHERE "
                + " AND ".join(holding_clauses)
                + " ORDER BY h.pool, h.rid, h.token",
                tuple(holding_params),
            )
            resource_rows = await tx.fetch_all(
                "SELECT pool, kind, state, COUNT(*) AS n FROM resources"
                + (" WHERE pool IN (" + ",".join("?" for _ in selected) + ")"
                   if selected else "")
                + " GROUP BY pool, kind, state",
                tuple(selected),
            )
            pending_where = " WHERE rolled_up_at IS NULL"
            pending_params: list[Any] = []
            if selected:
                placeholders = ",".join("?" for _ in selected)
                pending_where += f" AND pool IN ({placeholders})"
                pending_params.extend(selected)
            pending = await tx.fetch_one(
                "SELECT COUNT(*) AS n FROM usage_facts" + pending_where,
                tuple(pending_params),
            )
        totals: dict[str, Any] = {
            "releases": 0,
            "used": 0,
            "slots": 0,
            "outcomes": Counter(),
        }
        grouped: dict[str, dict[str, Any]] = {}
        oldest: float | None = None
        newest: float | None = None
        for fact in facts:
            released_at = float(fact["released_at"])
            oldest = released_at if oldest is None else min(oldest, released_at)
            newest = released_at if newest is None else max(newest, released_at)
            values = {
                "releases": 1,
                "used": int(fact["used"]),
                "slots": int(fact["slots"]),
                "outcomes": Counter({str(fact["outcome"]): 1}),
            }
            group_key = usage_group_key(
                group_by,
                consumer=fact["consumer"],
                target=fact["target"],
                pool=str(fact["pool"]),
                kind=str(fact["kind"]),
            )
            group = grouped.setdefault(
                group_key,
                {"key": group_key, "releases": 0, "used": 0, "slots": 0,
                 "outcomes": Counter()},
            )
            for target in (totals, group):
                target["releases"] += values["releases"]
                target["used"] += values["used"]
                target["slots"] += values["slots"]
                target["outcomes"].update(values["outcomes"])
        rows = sorted(
            grouped.values(),
            key=lambda row: (-int(row["used"]), -int(row["releases"]), str(row["key"])),
        )
        groups = []
        for row in rows[: max(0, limit)]:
            groups.append({**row, "outcomes": dict(row["outcomes"])})
        active_groups: dict[str, dict[str, Any]] = {}
        active_by_pool: Counter[str] = Counter()
        for holding in holdings:
            key = usage_group_key(
                group_by,
                consumer=holding["consumer"],
                target=holding["target"],
                pool=str(holding["pool"]),
                kind=str(holding["kind"]),
            )
            active = active_groups.setdefault(
                key, {"key": key, "leases": 0, "slots": 0}
            )
            active["leases"] += 1
            active["slots"] += int(holding["slots"])
            active_by_pool[str(holding["pool"])] += 1
        pools = []
        for name in names:
            counts: Counter[str] = Counter()
            kind = "(unknown)"
            for row in resource_rows:
                if str(row["pool"]) == name:
                    counts[str(row["state"])] += int(row["n"])
                    kind = str(row["kind"])
            pools.append(
                {
                    "name": name,
                    "kind": kind,
                    "total": sum(counts.values()),
                    "counts": dict(counts),
                    "open": counts["idle"] + counts["active"],
                    "active_leases": active_by_pool[name],
                    "waiting": 0,
                    "avg_health": None,
                }
            )
        return {
            "source": "database",
            "window": {
                "since": since,
                "until": until,
                "oldest": oldest,
                "newest": newest,
                "events": len(facts),
                "retained": int(retained["n"]),
                "capacity": None,
            },
            "group_by": group_by,
            "totals": {**totals, "outcomes": dict(totals["outcomes"])},
            "groups": groups,
            "groups_total": len(rows),
            "truncated": len(rows) > len(groups),
            "active": {
                "group_by": group_by,
                "groups": sorted(
                    active_groups.values(),
                    key=lambda row: (-int(row["slots"]), str(row["key"])),
                ),
            },
            "pools": pools,
            "watermark": await self._watermark([pool] if pool is not None else selected),
            "pending_facts": int(pending["n"]),
        }


async def insert_durable_event(
    tx: ControlTransaction,
    pool: str,
    type_: str,
    *,
    rid: str | None = None,
    data: dict[str, Any] | None = None,
    trace_id: str | None = None,
    now: float | None = None,
) -> int:
    created_at = time.time() if now is None else now
    await tx.execute(
        "INSERT INTO pool_events "
        "(event_id, pool, type, rid, intent_id, aggregate_version, data, trace_id, "
        "created_at) VALUES (?, ?, ?, ?, NULL, 0, ?, ?, ?)",
        (
            str(uuid.uuid4()),
            pool,
            type_,
            rid,
            json.dumps(data or {}, ensure_ascii=False, separators=(",", ":")),
            trace_id,
            created_at,
        ),
    )
    if tx.mysql:
        row = await tx.fetch_one("SELECT LAST_INSERT_ID() AS seq")
    else:
        row = await tx.fetch_one("SELECT last_insert_rowid() AS seq")
    return int(row["seq"]) if row else 0
