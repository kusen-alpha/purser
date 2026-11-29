"""Bounded retention for durable control-plane records."""

from __future__ import annotations

import time
from typing import Any

from purser.backends.mysql import MySqlStorage
from purser.backends.sqlite import SqliteStorage
from purser.control.reporting import ControlSql, ControlTransaction
from purser.control.validation_store import ValidationStore

_TERMINAL_INTENTS = ("succeeded", "failed", "compensated", "aborted")
_TERMINAL_HOLDINGS = ("released", "revoked", "expired")


class RetentionService:
    def __init__(self, storage: SqliteStorage | MySqlStorage) -> None:
        self._sql = ControlSql(storage)

    async def prune(
        self,
        *,
        pool: str | None = None,
        now: float | None = None,
        batch_size: int = 1000,
        affinity_hotspots: int = 8,
        validation_keep: int = 100,
    ) -> dict[str, int]:
        if batch_size < 1 or affinity_hotspots < 1 or validation_keep < 0:
            raise ValueError("retention limits must be non-negative and batch_size >= 1")
        current = time.time() if now is None else now
        result = {
            "intents": 0,
            "holdings": 0,
            "counters": 0,
            "affinity": 0,
            "events": 0,
            "usage_facts": 0,
            "usage_rollups": 0,
            "validation_jobs": 0,
        }
        async with self._sql.transaction(write=True) as tx:
            scope = "pool = ?" if pool is not None else "1 = 1"
            scope_params = (pool,) if pool is not None else ()
            terminal_intents = ",".join("?" for _ in _TERMINAL_INTENTS)
            terminal_holdings = ",".join("?" for _ in _TERMINAL_HOLDINGS)
            result["intents"] = await self._delete_batch(
                tx,
                "operation_intents",
                ("id",),
                f"{scope} AND status IN ({terminal_intents}) "
                "AND finished_at IS NOT NULL AND finished_at < ? "
                "ORDER BY finished_at, id",
                (*scope_params, *_TERMINAL_INTENTS, current - 7 * 86400),
                batch_size,
            )
            result["holdings"] = await self._delete_batch(
                tx,
                "consumer_holdings",
                ("pool", "token"),
                f"{scope} AND status IN ({terminal_holdings}) "
                "AND released_at IS NOT NULL AND released_at < ? "
                "ORDER BY released_at, token",
                (*scope_params, *_TERMINAL_HOLDINGS, current - 7 * 86400),
                batch_size,
            )
            result["counters"] = await self._delete_batch(
                tx,
                "consumer_counters",
                ("pool", "consumer"),
                f"{scope} AND active_count = 0 AND updated_at < ? "
                "AND NOT EXISTS (SELECT 1 FROM consumer_holdings h "
                "WHERE h.pool = consumer_counters.pool "
                "AND h.consumer = consumer_counters.consumer "
                "AND h.status IN ('prepared', 'active', 'releasing')) "
                "ORDER BY updated_at, consumer",
                (*scope_params, current - 86400),
                batch_size,
            )
            result["affinity"] = await self._delete_batch(
                tx,
                "affinity_stats",
                ("pool", "affinity_key", "rid"),
                f"{scope} AND last_used_at < ? ORDER BY last_used_at, rid",
                (*scope_params, current - 30 * 86400),
                batch_size,
            )
            result["affinity"] += await self._prune_hotspots(
                tx, pool, affinity_hotspots, batch_size
            )
            result["events"] = await self._delete_batch(
                tx,
                "pool_events",
                ("seq",),
                f"{scope} AND created_at < ? ORDER BY created_at, seq",
                (*scope_params, current - 30 * 86400),
                batch_size,
            )
            watermark = await self._watermark(tx, pool)
            fact_cutoff = min(current - 7 * 86400, watermark)
            result["usage_facts"] = await self._delete_batch(
                tx,
                "usage_facts",
                ("id",),
                f"{scope} AND rolled_up_at IS NOT NULL AND released_at <= ? "
                "ORDER BY released_at, id",
                (*scope_params, fact_cutoff),
                batch_size,
            )
            result["usage_rollups"] = await self._delete_batch(
                tx,
                "usage_rollups",
                ("grain", "bucket_start", "pool", "kind", "dimension", "dimension_key"),
                f"{scope} AND bucket_start < ? ORDER BY bucket_start, dimension_key",
                (*scope_params, current - 400 * 86400),
                batch_size,
            )
        storage = self._sql.storage
        if not isinstance(storage, (SqliteStorage, MySqlStorage)):
            return result
        if pool is not None:
            result["validation_jobs"] = await ValidationStore(storage).prune(
                pool, keep=validation_keep
            )
        else:
            async with self._sql.transaction() as tx:
                rows = await tx.fetch_all("SELECT DISTINCT pool FROM validation_jobs")
            for row in rows:
                result["validation_jobs"] += await ValidationStore(storage).prune(
                    str(row["pool"]), keep=validation_keep
                )
        return result

    async def _watermark(
        self, tx: ControlTransaction, pool: str | None
    ) -> float:
        params: tuple[Any, ...] = (pool,) if pool is not None else ()
        row = await tx.fetch_one(
            "SELECT MAX(f.released_at) AS watermark FROM usage_facts f "
            "WHERE f.rolled_up_at IS NOT NULL AND "
            + ("f.pool = ? AND " if pool is not None else "")
            + "NOT EXISTS (SELECT 1 FROM usage_facts p "
            "WHERE p.rolled_up_at IS NULL AND p.released_at <= f.released_at"
            + (" AND p.pool = ?" if pool is not None else "")
            + ")",
            params + ((pool,) if pool is not None else ()),
        )
        return float(row["watermark"] or 0.0) if row else 0.0

    async def _prune_hotspots(
        self,
        tx: ControlTransaction,
        pool: str | None,
        keep: int,
        batch_size: int,
    ) -> int:
        scope = "WHERE pool = ?" if pool is not None else ""
        params: tuple[Any, ...] = (pool,) if pool is not None else ()
        keys = await tx.fetch_all(
            "SELECT DISTINCT pool, affinity_key FROM affinity_stats "
            + scope
            + " ORDER BY pool, affinity_key LIMIT ?",
            (*params, batch_size),
        )
        excess: list[tuple[Any, ...]] = []
        for row in keys:
            remaining = batch_size - len(excess)
            if remaining == 0:
                break
            candidates = await tx.fetch_all(
                "SELECT pool, affinity_key, rid FROM affinity_stats "
                "WHERE pool = ? AND affinity_key = ? "
                "ORDER BY last_used_at DESC, rid LIMIT ? OFFSET ?",
                (row["pool"], row["affinity_key"], remaining, keep),
            )
            excess.extend(
                (item["pool"], item["affinity_key"], item["rid"])
                for item in candidates
            )
        if not excess:
            return 0
        placeholders = ",".join("(?, ?, ?)" for _ in excess)
        values = tuple(value for row in excess for value in row)
        return await tx.execute(
            "DELETE FROM affinity_stats WHERE (pool, affinity_key, rid) IN ("
            + placeholders
            + ")",
            values,
        )

    @staticmethod
    async def _delete_batch(
        tx: ControlTransaction,
        table: str,
        keys: tuple[str, ...],
        condition: str,
        params: tuple[Any, ...],
        limit: int,
    ) -> int:
        columns = ", ".join(keys)
        rows = await tx.fetch_all(
            f"SELECT {columns} FROM {table} WHERE {condition} LIMIT ?",
            (*params, limit),
        )
        if not rows:
            return 0
        key_placeholders = "(" + ", ".join("?" for _ in keys) + ")"
        placeholders = ",".join(key_placeholders for _ in rows)
        values = tuple(row[key] for row in rows for key in keys)
        return await tx.execute(
            f"DELETE FROM {table} WHERE ({columns}) IN ({placeholders})", values
        )
