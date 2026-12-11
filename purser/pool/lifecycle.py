"""Pool start/stop orchestration.

Kept separate from :class:`~purser.pool.pool.ResourcePool` so the facade class
stays a thin composition root.  ``reconcile`` stays on the pool itself: tests
monkeypatch it at instance level and ``start`` must dispatch through it.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from purser.backends.mysql import MySqlStorage
from purser.backends.sqlite import SqliteStorage
from purser.control.contracts import CONTROL_PROTOCOL_VERSION
from purser.control.reporting import EventService, ReportingService
from purser.control.retention import RetentionService
from purser.control.validation_store import ValidationStore
from purser.errors import BackendUnavailable, NotStarted, PoolExhausted

if TYPE_CHECKING:
    from purser.pool.pool import ResourcePool

logger = logging.getLogger("purser")


class LifecycleService:
    """Starts, waits for and tears down a pool's runtime."""

    def __init__(self, pool: ResourcePool[Any]) -> None:
        self.pool = pool
        self._phase5_started = False
        self._phase5_unsubscribe: Callable[[], None] | None = None

    async def start(self) -> None:
        pool = self.pool
        pool._ensure_process()
        pool._lease.mark_open()
        if pool._started:
            return
        try:
            await pool._binding.claim()
        except BaseException:
            await pool._binding.rollback()
            raise
        try:
            await pool._authority.acquire()
            pool._started = True
            await pool.bus.start()
            await pool._start_config_runtime()
            if pool.purser.maintenance_enabled:
                await pool._scheduler.start()
            pool._task_registry.start(pool._lease.reap_loop())
            pool._task_registry.start(pool._lease.serve_loop())
            if pool.purser.maintenance_enabled:
                pool._task_registry.start(pool._validation.background_loop())
            await pool._reconcile_leases()
            await self._warn_on_shared_writers_in_default_mode()
            if pool.storage.control_plane_version >= CONTROL_PROTOCOL_VERSION:
                pool._task_registry.start(self._phase5_runtime_loop())
            pool._control_ready = True
        except BaseException:
            pool._started = False
            pool._control_ready = False
            self._stop_phase5_runtime()
            await pool._stop_config_runtime()
            await pool.bus.stop()
            for task in pool._task_registry.pending():
                task.cancel()
            pool._task_registry.clear()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await pool._scheduler.stop()
            await pool._authority.release()
            await pool._binding.rollback()
            raise

    async def _warn_on_shared_writers_in_default_mode(self) -> None:
        """Warn when the default coordination path serves one shard from many writers.

        The default coordination path (``protocol_version`` 1) records usage in
        storage and the lease in coordination as two separate writes.  A joining
        instance's grace-free startup reconcile can land between another
        instance's usage bump and lease registration and zero the in-flight
        slot, so that path only arbitrates a shard safely with one live writer.
        Live leases at startup mean another instance is writing.
        """

        pool = self.pool
        state = await pool.storage.control_pool_state(pool.name)
        if int(state.get("protocol_version") or 1) >= CONTROL_PROTOCOL_VERSION:
            return
        try:
            live = await pool._coordination.active(pool.name)
        except BackendUnavailable:
            # A diagnostic must not turn a failed coordination read into a
            # startup failure of an otherwise fail-open v1 pool.
            return
        if live:
            logger.warning(
                "pool %r has %d live lease(s) registered by another instance "
                "while running the default coordination path. That path writes "
                "usage to storage and the lease to coordination separately, so "
                "a joining instance's startup reconcile can zero an in-flight "
                "acquire's slot; it is safe only with one live writer per "
                "storage shard. Drain every instance and call "
                "enable_control_plane(backfill=True), or converge to a single "
                "live writer.",
                pool.name,
                len(live),
            )

    async def _phase5_runtime_loop(self) -> None:
        """Activate phase-5 workers after an at-start or later v2 cutover."""

        pool = self.pool
        while not self._phase5_started:
            try:
                state = await pool.storage.control_pool_state(pool.name)
                if int(state.get("protocol_version") or 1) >= CONTROL_PROTOCOL_VERSION:
                    await self._start_phase5_runtime()
                    return
            except asyncio.CancelledError:
                raise
            except Exception:
                # A transient database failure must not kill the fallback poller.
                logger.exception("phase-5 runtime probe failed for pool %s", pool.name)
            await asyncio.sleep(0.5)

    async def _start_phase5_runtime(self) -> None:
        pool = self.pool
        if self._phase5_started:
            return
        storage = pool.storage
        if not isinstance(storage, (SqliteStorage, MySqlStorage)):
            return
        store = ValidationStore(storage)
        pool._validation.ensure_durable(store)
        events = EventService(storage, pool._coordination)

        async def wake_after_commit(_event: Any) -> None:
            # Domain services publish their local projection only after the SQL
            # transaction commits.  The payload is merely a hint; SSE always
            # re-reads the global database cursor.
            await events.wakeup.publish(pool.name, await events.latest_seq())

        self._phase5_unsubscribe = pool.bus.subscribe(wake_after_commit)
        reporting = ReportingService(storage)
        pool._task_registry.start(self._rollup_loop(reporting, pool.name))
        pool._task_registry.start(self._retention_loop(storage, pool.name))
        self._phase5_started = True

    async def _rollup_loop(self, reporting: ReportingService, pool: str) -> None:
        while True:
            try:
                result = await reporting.aggregate_usage(pool=pool, limit=1000)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("usage rollup worker failed for pool %s", pool)
                result = {"processed": 0}
            if not result["processed"]:
                await asyncio.sleep(0.5)

    async def _retention_loop(
        self, storage: SqliteStorage | MySqlStorage, pool: str
    ) -> None:
        retention = RetentionService(storage)
        while True:
            try:
                await retention.prune(pool=pool)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("control-plane retention worker failed for pool %s", pool)
            await asyncio.sleep(3600.0)

    def _stop_phase5_runtime(self) -> None:
        unsubscribe, self._phase5_unsubscribe = self._phase5_unsubscribe, None
        if unsubscribe is not None:
            unsubscribe()
        self._phase5_started = False

    async def ensure_started(self, operation: str) -> None:
        pool = self.pool
        pool._ensure_process()
        task = pool._start_task
        if task is not None and not task.done():
            # A pool created after Purser.start() is starting on a pending task;
            # wait for its reconcile to finish instead of racing acquisitions.
            # Shield it: cancelling one waiter (timeout/consumer cancellation)
            # must not cancel the start task shared by every other waiter.
            await asyncio.shield(task)
            return
        if pool._started:
            return
        purser = pool.purser
        if purser.started:
            await self.start()
            return
        if purser._ever_started:
            # close() was called; restarting a closed runtime is not supported
            # (sqlite connections are already torn down).
            raise NotStarted(
                pool.name,
                operation=operation,
                sync=bool(getattr(purser, "_sync_mode", False)),
            )
        # First runtime use: auto-start the Purser so scripts do not need to
        # know about start()/NotStarted.  The lock serializes concurrent
        # acquisitions so two waiters cannot race the Purser-level startup.
        async with purser._get_lifecycle_lock():
            if not purser.started:
                await purser.start()
        await self.start()

    async def close(self) -> None:
        pool = self.pool
        pool._ensure_process()
        pool._started = False
        pool._control_ready = False
        pool._lease.mark_closing()
        self._stop_phase5_runtime()
        start_task, pool._start_task = pool._start_task, None
        if start_task is not None and not start_task.done():
            start_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await start_task
        await pool._scheduler.stop()
        await pool._stop_config_runtime()
        await pool._validation.close()
        await pool._drain()
        try:
            # Shutdown must never wedge on a stuck heartbeat task.
            await asyncio.wait_for(pool._leases.close(), timeout=10.0)
        except asyncio.TimeoutError:
            logger.warning("lease manager close timed out for pool %s", pool.name)
        pending = pool._task_registry.cancel_pending()
        if pending:
            try:
                await asyncio.wait_for(
                    asyncio.gather(*pending, return_exceptions=True),
                    timeout=10.0,
                )
            except asyncio.TimeoutError:
                logger.warning(
                    "pool %s close timed out draining %d tasks", pool.name, len(pending)
                )
                for task in pending:
                    task.cancel()
        pool._task_registry.clear()
        # Fail in-flight waiters promptly so callers do not sleep until their
        # own timeout after the pool is closed.
        pool._wait_queue.fail_all(
            PoolExhausted(f"pool {pool.name} closed while waiting")
        )
        # A waiter may be mid-poll on shared storage, or a caller may still be
        # in its pre-queue acquire phase. Let those in-flight checks land
        # before teardown: closing a sqlite connection under a scan thread
        # crashes the interpreter.
        if pool._wait_queue.busy:
            try:
                await asyncio.wait_for(pool._wait_queue.idle.wait(), timeout=5.0)
            except asyncio.TimeoutError:
                logger.warning(
                    "pool %s close timed out draining waiter polls", pool.name
                )
        try:
            closer = getattr(pool.storage, "close", None)
            if closer is not None:
                result = closer()
                if inspect.isawaitable(result):
                    await result
            await pool._coordination.close()
        finally:
            try:
                await pool._authority.release()
                await pool._binding.release()
                pool.purser._release_pool_claims(pool)
            finally:
                await pool.bus.stop()
