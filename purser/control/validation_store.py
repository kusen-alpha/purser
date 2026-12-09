"""Durable validation job/item CAS, leases, cancellation and fencing."""

from __future__ import annotations

import time
from collections.abc import Awaitable, Callable, Sequence
from typing import Any

from purser.backends.mysql import MySqlStorage
from purser.backends.sqlite import SqliteStorage
from purser.control.reporting import (
    ControlSql,
    ControlTransaction,
    insert_durable_event,
)

_TERMINAL_JOBS = ("completed", "cancelled", "failed")


class ValidationStore:
    """SQL-authoritative validation state shared by every service instance."""

    def __init__(self, storage: SqliteStorage | MySqlStorage) -> None:
        self._sql = ControlSql(storage)

    @staticmethod
    def _ignore(tx: ControlTransaction, sql: str, params: tuple[Any, ...]) -> str:
        return sql.replace("INSERT OR IGNORE", "INSERT IGNORE") if tx.mysql else sql

    @staticmethod
    def _item_view(row: Any) -> dict[str, Any]:
        return {
            "id": str(row["rid"]),
            "pool": str(row["pool"]),
            "job_id": str(row["job_id"]),
            "rid": str(row["rid"]),
            "status": str(row["status"]),
            "attempt": int(row["attempt"]),
            "owner_id": row["owner_id"],
            "owner_generation": int(row["owner_generation"]),
            "lease_until": (
                float(row["lease_until"]) if row["lease_until"] is not None else None
            ),
            "fence": int(row["fence"]),
            "error": row["error"],
            "started_at": (
                float(row["started_at"]) if row["started_at"] is not None else None
            ),
            "finished_at": (
                float(row["finished_at"]) if row["finished_at"] is not None else None
            ),
        }

    @staticmethod
    async def _job_view(tx: ControlTransaction, row: Any) -> dict[str, Any]:
        counts = await tx.fetch_one(
            "SELECT SUM(CASE WHEN status IN ('pending', 'leased', 'running') "
            "THEN 1 ELSE 0 END) AS pending, "
            "SUM(CASE WHEN status = 'failed' AND error IS NOT NULL "
            "THEN 1 ELSE 0 END) AS errors, COALESCE(SUM(attempt), 0) AS attempts "
            "FROM validation_job_items "
            "WHERE pool = ? AND job_id = ?",
            (str(row["pool"]), str(row["job_id"])),
        )
        error_rows = await tx.fetch_all(
            "SELECT rid, error FROM validation_job_items WHERE pool = ? "
            "AND job_id = ? AND status = 'failed' AND error IS NOT NULL "
            "ORDER BY finished_at DESC, rid LIMIT 100",
            (str(row["pool"]), str(row["job_id"])),
        )
        pending = int((counts or {}).get("pending") or 0)
        return {
            "id": str(row["job_id"]),
            "job_id": str(row["job_id"]),
            "pool": str(row["pool"]),
            "status": str(row["status"]),
            "total": int(row["total"]),
            "done": int(row["done"]),
            "alive": int(row["alive"]),
            "failed": int(row["failed"]),
            "skipped": int(row["skipped"]),
            "errors": [
                {"rid": str(item["rid"]), "error": str(item["error"])}
                for item in error_rows
            ],
            "created_at": float(row["created_at"]),
            "updated_at": float(row["updated_at"]),
            "finished_at": (
                float(row["finished_at"]) if row["finished_at"] is not None else None
            ),
            "operator": str(row["operator"]),
            "pending": pending,
            "attempts": int((counts or {}).get("attempts") or 0),
            "cancelled": str(row["status"]) == "cancelled",
        }

    async def create_job(
        self,
        pool: str,
        job_id: str,
        rids: Sequence[str],
        operator: str,
        *,
        now: float | None = None,
    ) -> dict[str, Any]:
        """Idempotently create a queued job and its pending items."""

        if not job_id:
            raise ValueError("job_id must be non-empty")
        unique = list(dict.fromkeys(str(rid) for rid in rids if str(rid)))
        created_at = time.time() if now is None else now
        async with self._sql.transaction(write=True) as tx:
            inserted = await tx.execute(
                self._ignore(
                    tx,
                    "INSERT OR IGNORE INTO validation_jobs "
                    "(pool, job_id, status, total, done, alive, failed, skipped, "
                    "operator, created_at, updated_at, finished_at) "
                    "VALUES (?, ?, ?, ?, 0, 0, 0, 0, ?, ?, ?, ?)",
                    (
                        pool,
                        job_id,
                        "completed" if not unique else "queued",
                        len(unique),
                        operator,
                        created_at,
                        created_at,
                        created_at if not unique else None,
                    ),
                ),
                (pool, job_id, "completed" if not unique else "queued", len(unique),
                 operator, created_at, created_at,
                 created_at if not unique else None),
            )
            row = await tx.fetch_one(
                "SELECT * FROM validation_jobs WHERE pool = ? AND job_id = ?",
                (pool, job_id),
            )
            if row is None:
                raise RuntimeError("validation job insert did not persist")
            if not inserted and str(row["status"]) in _TERMINAL_JOBS:
                existing = await tx.fetch_all(
                    "SELECT rid FROM validation_job_items WHERE pool = ? AND job_id = ?",
                    (pool, job_id),
                )
                if not set(unique).issubset({str(item["rid"]) for item in existing}):
                    raise ValueError("cannot append items to a terminal validation job")
            before = await tx.fetch_one(
                "SELECT COUNT(*) AS n FROM validation_job_items "
                "WHERE pool = ? AND job_id = ?",
                (pool, job_id),
            )
            cancelling = not inserted and str(row["status"]) == "cancelling"
            item_status = "cancelled" if cancelling else "pending"
            finished_at = created_at if cancelling else None
            for rid in unique:
                await tx.execute(
                    self._ignore(
                        tx,
                        "INSERT OR IGNORE INTO validation_job_items "
                        "(pool, job_id, rid, status, finished_at) "
                        "VALUES (?, ?, ?, ?, ?)",
                        (pool, job_id, rid),
                    ),
                    (pool, job_id, rid, item_status, finished_at),
                )
            count = await tx.fetch_one(
                "SELECT COUNT(*) AS n FROM validation_job_items "
                "WHERE pool = ? AND job_id = ?",
                (pool, job_id),
            )
            total = int(count["n"])
            added = total - int(before["n"])
            if not inserted:
                status = str(row["status"])
                if status not in _TERMINAL_JOBS:
                    done = int(row["done"]) + (added if cancelling else 0)
                    skipped = int(row["skipped"]) + (added if cancelling else 0)
                    if cancelling and done >= total:
                        status = "cancelled"
                    await tx.execute(
                        "UPDATE validation_jobs SET total = ?, done = ?, "
                        "skipped = ?, status = ?, finished_at = ?, updated_at = ? "
                        "WHERE pool = ? AND job_id = ?",
                        (
                            total,
                            done,
                            skipped,
                            status,
                            created_at if status == "cancelled" else None,
                            created_at,
                            pool,
                            job_id,
                        ),
                    )
                    if added:
                        await insert_durable_event(
                            tx,
                            pool,
                            "validate_job_extended",
                            data={
                                "job_id": job_id,
                                "added": added,
                                "total": total,
                                "cancelled": cancelling,
                            },
                            now=created_at,
                        )
            if inserted:
                await insert_durable_event(
                    tx,
                    pool,
                    "validate_job_started",
                    data={"job_id": job_id, "total": total, "operator": operator},
                    now=created_at,
                )
            row = await tx.fetch_one(
                "SELECT * FROM validation_jobs WHERE pool = ? AND job_id = ?",
                (pool, job_id),
            )
            return await self._job_view(tx, row)

    async def list_jobs(
        self, pool: str, *, limit: int = 100, include_items: bool = False
    ) -> list[dict[str, Any]]:
        if limit < 1:
            raise ValueError("limit must be >= 1")
        async with self._sql.transaction() as tx:
            rows = await tx.fetch_all(
                "SELECT j.*, (SELECT COALESCE(SUM(i.attempt), 0) "
                "FROM validation_job_items i WHERE i.pool = j.pool "
                "AND i.job_id = j.job_id) AS attempts FROM validation_jobs j "
                "WHERE j.pool = ? ORDER BY j.created_at DESC, j.job_id LIMIT ?",
                (pool, limit),
            )
            if include_items:
                return [await self._job_view(tx, row) for row in rows]
            return [
                {
                    "id": str(row["job_id"]),
                    "job_id": str(row["job_id"]),
                    "pool": pool,
                    "status": str(row["status"]),
                    "total": int(row["total"]),
                    "done": int(row["done"]),
                    "alive": int(row["alive"]),
                    "failed": int(row["failed"]),
                    "skipped": int(row["skipped"]),
                    "operator": str(row["operator"]),
                    "created_at": float(row["created_at"]),
                    "updated_at": float(row["updated_at"]),
                    "finished_at": (
                        float(row["finished_at"])
                        if row["finished_at"] is not None
                        else None
                    ),
                    "pending": max(0, int(row["total"]) - int(row["done"])),
                    "attempts": int(row["attempts"]),
                    "errors": [],
                    "cancelled": str(row["status"]) == "cancelled",
                }
                for row in rows
            ]

    async def get_job(self, pool: str, job_id: str) -> dict[str, Any] | None:
        async with self._sql.transaction() as tx:
            row = await tx.fetch_one(
                "SELECT * FROM validation_jobs WHERE pool = ? AND job_id = ?",
                (pool, job_id),
            )
            return await self._job_view(tx, row) if row is not None else None

    async def job_items(self, pool: str, job_id: str) -> list[dict[str, Any]]:
        async with self._sql.transaction() as tx:
            rows = await tx.fetch_all(
                "SELECT * FROM validation_job_items WHERE pool = ? AND job_id = ? "
                "ORDER BY rid",
                (pool, job_id),
            )
            return [self._item_view(row) for row in rows]

    async def claim_item(
        self,
        pool: str,
        owner_id: str,
        *,
        job_id: str | None = None,
        lease_seconds: float = 30.0,
        now: float | None = None,
    ) -> dict[str, Any] | None:
        """CAS-claim pending work or take over an expired lease."""

        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be > 0")
        claimed_at = time.time() if now is None else now
        lease_until = claimed_at + lease_seconds
        async with self._sql.transaction(write=True) as tx:
            clauses = [
                "i.pool = ?",
                "j.status IN ('queued', 'running', 'cancelling')",
                "(i.status = 'pending' OR (i.status IN ('leased', 'running') "
                "AND COALESCE(i.lease_until, 0) <= ?))",
            ]
            params: list[Any] = [pool, claimed_at]
            if job_id is not None:
                clauses.append("i.job_id = ?")
                params.append(job_id)
            params.append(1)
            lock = " FOR UPDATE" if tx.mysql else ""
            rows = await tx.fetch_all(
                "SELECT i.* FROM validation_job_items i "
                "JOIN validation_jobs j ON j.pool = i.pool AND j.job_id = i.job_id "
                "WHERE " + " AND ".join(clauses)
                + " ORDER BY i.job_id, i.rid LIMIT ?" + lock,
                tuple(params),
            )
            if not rows:
                return None
            item = rows[0]
            changed = await tx.execute(
                "UPDATE validation_job_items SET status = 'leased', "
                "attempt = attempt + 1, owner_id = ?, "
                "owner_generation = owner_generation + 1, lease_until = ?, "
                "fence = fence + 1, error = CASE WHEN status = 'pending' THEN NULL "
                "ELSE 'validation lease expired' END "
                "WHERE pool = ? AND job_id = ? AND rid = ? AND status = ? "
                "AND (lease_until IS NULL OR lease_until <= ?)",
                (
                    owner_id,
                    lease_until,
                    pool,
                    str(item["job_id"]),
                    str(item["rid"]),
                    str(item["status"]),
                    claimed_at,
                ),
            )
            if changed != 1:
                return None
            await tx.execute(
                "UPDATE validation_jobs SET status = 'running', updated_at = ? "
                "WHERE pool = ? AND job_id = ? AND status = 'queued'",
                (claimed_at, pool, str(item["job_id"])),
            )
            row = await tx.fetch_one(
                "SELECT * FROM validation_job_items "
                "WHERE pool = ? AND job_id = ? AND rid = ?",
                (pool, str(item["job_id"]), str(item["rid"])),
            )
            return self._item_view(row)

    async def mark_running(
        self,
        pool: str,
        job_id: str,
        rid: str,
        owner_id: str,
        *,
        owner_generation: int,
        fence: int,
        now: float | None = None,
    ) -> bool:
        updated_at = time.time() if now is None else now
        async with self._sql.transaction(write=True) as tx:
            changed = await tx.execute(
                "UPDATE validation_job_items SET status = 'running', "
                "started_at = COALESCE(started_at, ?) WHERE pool = ? AND job_id = ? "
                "AND rid = ? AND status = 'leased' AND owner_id = ? "
                "AND owner_generation = ? AND fence = ?",
                (updated_at, pool, job_id, rid, owner_id, owner_generation, fence),
            )
            return changed == 1

    async def heartbeat_item(
        self,
        pool: str,
        job_id: str,
        rid: str,
        owner_id: str,
        *,
        owner_generation: int,
        fence: int,
        lease_until: float,
    ) -> bool:
        async with self._sql.transaction(write=True) as tx:
            changed = await tx.execute(
                "UPDATE validation_job_items SET lease_until = ? WHERE pool = ? "
                "AND job_id = ? AND rid = ? AND status = 'running' AND owner_id = ? "
                "AND owner_generation = ? AND fence = ? AND lease_until > ?",
                (lease_until, pool, job_id, rid, owner_id, owner_generation, fence,
                 time.time()),
            )
            return changed == 1

    async def complete_item(
        self,
        pool: str,
        job_id: str,
        rid: str,
        owner_id: str,
        *,
        owner_generation: int,
        fence: int,
        alive: bool,
        error: str | None = None,
        now: float | None = None,
        apply_result: Callable[
            [ControlTransaction, str, str, bool, str | None], Awaitable[None]
        ]
        | None = None,
    ) -> bool:
        """Persist a result only while every owner/fence predicate still holds."""

        finished_at = time.time() if now is None else now
        async with self._sql.transaction(write=True) as tx:
            changed = await tx.execute(
                "UPDATE validation_job_items SET status = ?, finished_at = ?, "
                "lease_until = NULL, error = ? WHERE pool = ? AND job_id = ? "
                "AND rid = ? AND status = 'running' AND owner_id = ? "
                "AND owner_generation = ? AND fence = ?",
                (
                    "completed" if alive else "failed",
                    finished_at,
                    None if alive else (error or "validation failed"),
                    pool,
                    job_id,
                    rid,
                    owner_id,
                    owner_generation,
                    fence,
                ),
            )
            if changed != 1:
                return False
            if apply_result is not None:
                await apply_result(tx, pool, rid, alive, error)
            job = await tx.fetch_one(
                "SELECT * FROM validation_jobs WHERE pool = ? AND job_id = ?",
                (pool, job_id),
            )
            if job is None:
                raise RuntimeError("validation item has no parent job")
            done = int(job["done"]) + 1
            terminal = done >= int(job["total"])
            status = str(job["status"])
            if terminal:
                status = "cancelled" if status == "cancelling" else "completed"
            await tx.execute(
                "UPDATE validation_jobs SET done = ?, alive = alive + ?, "
                "failed = failed + ?, status = ?, finished_at = ?, updated_at = ? "
                "WHERE pool = ? AND job_id = ?",
                (
                    done,
                    1 if alive else 0,
                    0 if alive else 1,
                    status,
                    finished_at if terminal else None,
                    finished_at,
                    pool,
                    job_id,
                ),
            )
            item = await tx.fetch_one(
                "SELECT * FROM validation_job_items "
                "WHERE pool = ? AND job_id = ? AND rid = ?",
                (pool, job_id, rid),
            )
            await insert_durable_event(
                tx,
                pool,
                "validate_item_finished",
                rid=rid,
                data={
                    "job_id": job_id,
                    "status": "completed" if alive else "failed",
                    "attempt": int(item["attempt"]),
                    "owner_generation": owner_generation,
                    "fence": fence,
                },
                now=finished_at,
            )
            if terminal:
                await insert_durable_event(
                    tx,
                    pool,
                    "validate_job_finished",
                    data={
                        "job_id": job_id,
                        "status": status,
                        "alive": int(job["alive"]) + (1 if alive else 0),
                        "failed": int(job["failed"]) + (0 if alive else 1),
                        "skipped": int(job["skipped"]),
                    },
                    now=finished_at,
                )
            return True

    async def fail_item(
        self,
        pool: str,
        job_id: str,
        rid: str,
        owner_id: str,
        *,
        owner_generation: int,
        fence: int,
        error: str,
        now: float | None = None,
    ) -> bool:
        return await self.complete_item(
            pool,
            job_id,
            rid,
            owner_id,
            owner_generation=owner_generation,
            fence=fence,
            alive=False,
            error=error,
            now=now,
        )

    async def cancel_job(
        self, pool: str, job_id: str, *, now: float | None = None
    ) -> dict[str, Any] | None:
        """Cancel only pending items; leased/running probes finish normally."""

        cancelled_at = time.time() if now is None else now
        async with self._sql.transaction(write=True) as tx:
            job = await tx.fetch_one(
                "SELECT * FROM validation_jobs WHERE pool = ? AND job_id = ?",
                (pool, job_id),
            )
            if job is None:
                return None
            view = await self._job_view(tx, job)
            if str(job["status"]) in _TERMINAL_JOBS:
                return {**view, "cancelled": False}
            skipped = await tx.execute(
                "UPDATE validation_job_items SET status = 'cancelled', "
                "finished_at = ?, lease_until = NULL WHERE pool = ? AND job_id = ? "
                "AND status = 'pending'",
                (cancelled_at, pool, job_id),
            )
            done = int(job["done"]) + skipped
            status = "cancelled" if done >= int(job["total"]) else "cancelling"
            await tx.execute(
                "UPDATE validation_jobs SET status = ?, done = ?, "
                "skipped = skipped + ?, finished_at = ?, updated_at = ? "
                "WHERE pool = ? AND job_id = ?",
                (
                    status,
                    done,
                    skipped,
                    cancelled_at if status == "cancelled" else None,
                    cancelled_at,
                    pool,
                    job_id,
                ),
            )
            if str(job["status"]) != "cancelling":
                await insert_durable_event(
                    tx,
                    pool,
                    "validate_job_cancelling",
                    data={"job_id": job_id, "skipped": skipped},
                    now=cancelled_at,
                )
            if status == "cancelled" and str(job["status"]) != "cancelled":
                await insert_durable_event(
                    tx,
                    pool,
                    "validate_job_finished",
                    data={
                        "job_id": job_id,
                        "status": "cancelled",
                        "alive": int(job["alive"]),
                        "failed": int(job["failed"]),
                        "skipped": int(job["skipped"]) + skipped,
                    },
                    now=cancelled_at,
                )
            row = await tx.fetch_one(
                "SELECT * FROM validation_jobs WHERE pool = ? AND job_id = ?",
                (pool, job_id),
            )
            return {**await self._job_view(tx, row), "cancelled": True}

    async def recover_expired(
        self, pool: str, *, now: float | None = None
    ) -> int:
        """Make expired leases claimable; the next claim advances generation."""

        expired_at = time.time() if now is None else now
        async with self._sql.transaction(write=True) as tx:
            return await tx.execute(
                "UPDATE validation_job_items SET status = 'pending', owner_id = NULL, "
                "lease_until = NULL, error = 'validation lease expired' "
                "WHERE pool = ? AND status IN ('leased', 'running') "
                "AND COALESCE(lease_until, 0) <= ?",
                (pool, expired_at),
            )

    async def prune(
        self, pool: str, *, keep: int = 100, older_than: float = 30 * 86400
    ) -> int:
        """Retain the newest terminal jobs and at least 30 days of history."""

        cutoff = time.time() - older_than
        async with self._sql.transaction(write=True) as tx:
            rows = await tx.fetch_all(
                "SELECT job_id FROM validation_jobs WHERE pool = ? "
                "AND status IN ('completed', 'cancelled', 'failed') "
                "AND finished_at < ? ORDER BY finished_at DESC, job_id",
                (pool, cutoff),
            )
            removed = 0
            for row in rows[max(0, keep):]:
                await tx.execute(
                    "DELETE FROM validation_job_items WHERE pool = ? AND job_id = ?",
                    (pool, str(row["job_id"])),
                )
                await tx.execute(
                    "DELETE FROM validation_jobs WHERE pool = ? AND job_id = ?",
                    (pool, str(row["job_id"])),
                )
                removed += 1
            return removed
