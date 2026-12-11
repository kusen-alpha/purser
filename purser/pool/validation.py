"""Health validation: single probes, background sampling and batch jobs."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Sequence
from typing import Any, cast

from purser.backends.base import ResourcePatch
from purser.backends.mysql import MySqlStorage
from purser.backends.sqlite import SqliteStorage
from purser.config import PoolConfig
from purser.control.reporting import (
    ControlTransaction,
    control_plane_enabled,
    insert_durable_event,
)
from purser.control.validation_store import ValidationStore
from purser.core.health import HealthReport, ValidationGate
from purser.core.meta import ResourceMeta
from purser.core.resource import SiteFailure
from purser.core.state import ResourceState
from purser.core.views import ValidateJobCancelView, ValidateJobView
from purser.errors import BadConfig, BadState
from purser.facade._helpers import _now
from purser.pool.context import PoolContext, require_resource
from purser.pool.state_ops import StateOps
from purser.pool.validation_jobs import ValidationJobs

logger = logging.getLogger("purser")

ValidationProbe = Callable[[str, int], Awaitable[HealthReport | bool]]


async def probe_resource(ctx: PoolContext, rid: str, attempt: int) -> HealthReport:
    """Repeatable external probe without local health/state transitions.

    The durable worker may invoke this more than once after a crash.  Adapter
    authors must therefore keep validators safe to repeat; applying the report
    to scheduling state remains a separate, fenced runtime concern.
    """

    del attempt
    resource = await require_resource(ctx, rid)
    try:
        return cast(HealthReport, await ctx.adapter.validate_with_checks(resource))
    except BadConfig:
        raise
    except Exception as exc:
        ctx.guard_error("validate", exc)
        return HealthReport.fail(str(exc))


class DurableValidationRunner:
    """At-least-once external probing with fenced, at-most-once persistence.

    This service is deliberately independent of ``ValidationService``'s local
    queue.  The runtime layer starts one or more runners per v2 pool and injects
    a repeatable probe; query/cancel routes only need the shared store.
    """

    def __init__(
        self,
        store: ValidationStore,
        *,
        owner_id: str,
        probe: ValidationProbe,
        apply_result: Callable[
            [ControlTransaction, str, str, bool, str | None], Awaitable[None]
        ]
        | None = None,
        spawn: Callable[[Any], asyncio.Task[Any]] = asyncio.create_task,
        lease_seconds: float = 30.0,
        poll_interval: float = 0.5,
    ) -> None:
        self._store = store
        self._owner_id = owner_id
        self._probe = probe
        self._apply_result = apply_result
        self._spawn = spawn
        self._lease_seconds = lease_seconds
        self._poll_interval = poll_interval
        self._task: asyncio.Task[None] | None = None

    @property
    def owner_id(self) -> str:
        return self._owner_id

    async def create_job(
        self, pool: str, job_id: str, rids: Sequence[str], operator: str
    ) -> dict[str, Any]:
        return await self._store.create_job(pool, job_id, rids, operator)

    async def run_once(self, pool: str, *, job_id: str | None = None) -> bool:
        item = await self._store.claim_item(
            pool,
            self._owner_id,
            job_id=job_id,
            lease_seconds=self._lease_seconds,
        )
        if item is None:
            return False
        rid = str(item["rid"])
        claimed_job = str(item["job_id"])
        generation = int(item["owner_generation"])
        fence = int(item["fence"])
        running = await self._store.mark_running(
            pool,
            claimed_job,
            rid,
            self._owner_id,
            owner_generation=generation,
            fence=fence,
        )
        if not running:
            return True
        try:
            report = await self._probe(rid, int(item["attempt"]))
        except asyncio.CancelledError:
            # Do not persist a fabricated failure.  The lease expires and any
            # instance can repeat the external probe.
            raise
        except Exception as exc:
            logger.exception("durable validate %s failed for %s", claimed_job, rid)
            report = HealthReport.fail(str(exc))
        alive = report if isinstance(report, bool) else report.alive
        error = None if alive else (
            "validation failed" if isinstance(report, bool) else report.error
        )
        await self._store.complete_item(
            pool,
            claimed_job,
            rid,
            self._owner_id,
            owner_generation=generation,
            fence=fence,
            alive=alive,
            error=error,
            apply_result=self._apply_result,
        )
        return True

    async def run_forever(self, pool: str, *, job_id: str | None = None) -> None:
        while True:
            try:
                worked = await self.run_once(pool, job_id=job_id)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("durable validation worker failed for pool %s", pool)
                worked = False
            if not worked:
                await asyncio.sleep(self._poll_interval)

    def start(self, pool: str, *, job_id: str | None = None) -> asyncio.Task[None]:
        if self._task is None or self._task.done():
            self._task = self._spawn(self.run_forever(pool, job_id=job_id))
        return self._task

    async def stop(self) -> None:
        task, self._task = self._task, None
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass


class ValidationService:
    def __init__(
        self,
        ctx: PoolContext,
        state: StateOps,
        *,
        gate: ValidationGate,
        semaphore: asyncio.Semaphore,
        jobs: ValidationJobs,
        spawn: Callable[[Any], asyncio.Task[Any]],
        serve_waiters: Callable[[], Awaitable[Any]] | None = None,
    ) -> None:
        self.ctx = ctx
        self.state = state
        self._gate = gate
        self._sem = semaphore
        self._jobs = jobs
        self._queues: dict[str, asyncio.Queue[str]] = {}
        self._durable_runner: DurableValidationRunner | None = None
        self._spawn = spawn
        self._serve_waiters = serve_waiters

    def ensure_durable(self, store: ValidationStore) -> DurableValidationRunner:
        """Create the shared v2 runner once and start it when the pool is live."""

        if self._durable_runner is None:
            self._durable_runner = DurableValidationRunner(
                store,
                owner_id=str(self.ctx.purser.instance_id),
                probe=lambda rid, attempt: probe_resource(self.ctx, rid, attempt),
                apply_result=self._apply_durable_result,
                spawn=self._spawn,
            )
        if self.ctx.purser.started:
            self._durable_runner.start(self.ctx.name)
        return self._durable_runner

    async def close(self) -> None:
        runner, self._durable_runner = self._durable_runner, None
        if runner is not None:
            await runner.stop()

    def bind_waker(self, waker: Callable[[], Awaitable[Any]]) -> None:
        self._serve_waiters = waker

    def reload(self, cfg: PoolConfig) -> None:
        self._gate = ValidationGate(
            stale_after=cfg.stale_after,
            background_interval=cfg.background_interval,
            sample=cfg.background_validate_sample,
        )
        self._sem = asyncio.Semaphore(cfg.validate_workers)

    # -- background sampling ----------------------------------------------

    async def background_loop(self) -> None:
        while True:
            await asyncio.sleep(max(1.0, self.ctx.cfg.background_interval))
            try:
                await self.background_stale()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception(
                    "background validation failed for pool %s", self.ctx.name
                )

    async def background_stale(self, budget: int = 32) -> int:
        """Sample stale IDLE resources and refresh them proactively."""

        checked = 0
        async for resource in self.ctx.storage.scan(
            self.ctx.name, states={ResourceState.IDLE}
        ):
            if checked >= budget:
                break
            if not self._gate.due_background(resource):
                continue
            checked += 1
            await self._validate_in_background(resource.id)
        return checked

    async def _validate_in_background(self, rid: str) -> None:
        try:
            await self.validate(rid)
        except Exception:
            logger.exception("background validate %s failed", rid)

    # -- batch validate jobs ----------------------------------------------

    def start_job(
        self, job_id: str, rids: Sequence[str], operator: str
    ) -> ValidateJobView | Awaitable[ValidateJobView]:
        """Start a legacy local job or durably enqueue a control-plane v2 job.

        SQL-backed pools return an awaitable so the catalog can finish the
        transactional job insert before acknowledging an import.  Memory pools
        retain the historical synchronous return value.
        """

        if isinstance(self.ctx.storage, (SqliteStorage, MySqlStorage)):
            return self._start_sql_job(job_id, list(rids), operator)
        return self._start_local_job(job_id, rids, operator)

    async def _start_sql_job(
        self, job_id: str, rids: list[str], operator: str
    ) -> ValidateJobView:
        storage = self.ctx.storage
        assert isinstance(storage, (SqliteStorage, MySqlStorage))
        if await control_plane_enabled(storage, self.ctx.name):
            runner = self.ensure_durable(ValidationStore(storage))
            job = await runner.create_job(self.ctx.name, job_id, rids, operator)
            self._jobs.put(job_id, dict(job))
            return cast(ValidateJobView, job)
        return self._start_local_job(job_id, rids, operator)

    def _start_local_job(
        self, job_id: str, rids: Sequence[str], operator: str
    ) -> ValidateJobView:
        """Track a batch validation run under ``job_id`` (the import batch id).

        Workers pull from a shared queue so a cancellation stops pending
        items while in-flight probes finish normally.
        """

        now = _now()
        existing = self._jobs.get(job_id)
        queue = self._queues.get(job_id)
        if existing is not None and queue is not None and existing["status"] in (
            "running",
            "cancelling",
        ):
            for rid in rids:
                queue.put_nowait(rid)
            existing["total"] += len(rids)
            existing["updated_at"] = now
            return self._view(existing)
        self._prune()
        job = {
            "id": job_id,
            "pool": self.ctx.name,
            "status": "running",
            "total": len(rids),
            "done": 0,
            "alive": 0,
            "failed": 0,
            "skipped": 0,
            "errors": [],
            "created_at": now,
            "updated_at": now,
            "operator": operator,
            "cancelled": False,
        }
        self._jobs.put(job_id, job)
        queue = asyncio.Queue()
        self._queues[job_id] = queue
        for rid in rids:
            queue.put_nowait(rid)
        workers = max(1, min(self.ctx.cfg.validate_workers, len(rids)))
        for _ in range(workers):
            self._spawn(self._worker(job_id))
        self.ctx.bus.publish(
            "validate_job_started",
            self.ctx.name,
            data={"job_id": job_id, "total": job["total"]},
        )
        return self._view(job)

    async def _worker(self, job_id: str) -> None:
        queue = self._queues.get(job_id)
        job = self._jobs.get(job_id)
        if queue is None or job is None:
            return
        while True:
            try:
                rid = queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            if job["cancelled"]:
                job["skipped"] += 1
                job["done"] += 1
                job["updated_at"] = _now()
                self._finish_job(job_id)
                continue
            try:
                report = await self.validate(rid, operator=job["operator"])
                if report.alive:
                    job["alive"] += 1
                else:
                    job["failed"] += 1
            except Exception as exc:
                job["failed"] += 1
                job["errors"].append({"rid": rid, "error": str(exc)})
                if len(job["errors"]) > 100:
                    del job["errors"][0]
                logger.exception("batch validate %s failed for %s", job_id, rid)
            finally:
                job["done"] += 1
                job["updated_at"] = _now()
                self._finish_job(job_id)

    def _finish_job(self, job_id: str) -> None:
        job = self._jobs.get(job_id)
        if job is None or job["done"] < job["total"]:
            return
        if job["status"] == "running" or job["status"] == "cancelling":
            job["status"] = "cancelled" if job["cancelled"] else "completed"
            job["updated_at"] = _now()
            self.ctx.bus.publish(
                "validate_job_finished",
                self.ctx.name,
                data={
                    "job_id": job_id,
                    "status": job["status"],
                    "alive": job["alive"],
                    "failed": job["failed"],
                    "skipped": job["skipped"],
                },
            )

    def _view(self, job: dict[str, Any]) -> ValidateJobView:
        return {
            "id": job["id"],
            "pool": job["pool"],
            "status": job["status"],
            "total": job["total"],
            "done": job["done"],
            "alive": job["alive"],
            "failed": job["failed"],
            "skipped": job["skipped"],
            "errors": list(job["errors"]),
            "created_at": job["created_at"],
            "updated_at": job["updated_at"],
            "operator": job["operator"],
            "pending": max(0, job["total"] - job["done"]),
            "attempts": 0,
        }

    def jobs(self) -> list[ValidateJobView]:
        return [
            self._view(job)
            for job in sorted(
                self._jobs.values(),
                key=lambda item: item["created_at"],
                reverse=True,
            )
        ]

    def job(self, job_id: str) -> ValidateJobView | None:
        job = self._jobs.get(job_id)
        return None if job is None else self._view(job)

    def cancel_job(self, job_id: str) -> ValidateJobCancelView | None:
        job = self._jobs.get(job_id)
        if job is None:
            return None
        if job["status"] not in ("running", "cancelling"):
            view = self._view(job)
            return {**view, "cancelled": False}
        job["cancelled"] = True
        job["status"] = "cancelling" if job["done"] < job["total"] else "cancelled"
        job["updated_at"] = _now()
        queue = self._queues.get(job_id)
        if queue is not None:
            while not queue.empty():
                queue.get_nowait()
                job["skipped"] += 1
                job["done"] += 1
        self._finish_job(job_id)
        return {**self._view(job), "cancelled": True}

    def _prune(self, keep: int = 100) -> None:
        terminal = self._jobs.terminal_ids()
        for job_id in terminal[:-keep]:
            self._jobs.discard(job_id)
            self._queues.pop(job_id, None)

    # -- probes -----------------------------------------------------------

    async def _apply_durable_result(
        self,
        tx: ControlTransaction,
        pool: str,
        rid: str,
        alive: bool,
        error: str | None,
    ) -> None:
        storage = self.ctx.storage
        assert isinstance(storage, (SqliteStorage, MySqlStorage))
        row = await tx.fetch_one(
            "SELECT * FROM resources WHERE pool = ? AND id = ?", (pool, rid)
        )
        if row is None:
            return
        resource = storage._deserialize(row)
        now = _now()
        event: str | None = None
        if alive:
            if resource.state is ResourceState.DRAINING:
                return
            resource.health.update(alive=True, now=now)
            meta = ResourceMeta(resource.meta)
            meta.last_validated_at = resource.health.last_checked_at
            meta.needs_validate = 0
            patch = ResourcePatch(
                state=(
                    ResourceState.IDLE
                    if resource.state in {ResourceState.NEW, ResourceState.VALIDATING}
                    else None
                ),
                health=resource.health,
                meta_patch=meta,
            )
            event = "validate_ok"
        else:
            if resource.state not in {
                ResourceState.NEW,
                ResourceState.VALIDATING,
                ResourceState.IDLE,
                ResourceState.ACTIVE,
            }:
                return
            reason = error or "validation failed"
            resource.health.update(alive=False, error=reason, now=now)
            policy = self.ctx.cfg.quarantine
            created = resource.created_at or now
            fail_count = resource.health.consecutive_failures
            threshold = policy.threshold_for(created, now)
            meta = ResourceMeta(resource.meta)
            meta.last_failure_reason = reason
            if fail_count >= threshold:
                target = ResourceState.BANNED
                meta.banned_at = now
                meta.banned_reason = reason
                next_available_at = None
                event = "banned"
            else:
                target = ResourceState.QUARANTINED
                duration = policy.duration(fail_count)
                meta.quarantine_until = now + duration
                next_available_at = now + duration
                event = "quarantined"
            patch = ResourcePatch(
                state=target,
                health=resource.health,
                next_available_at=next_available_at,
                meta_patch=meta,
            )
        patch.apply(resource)
        values = storage._serialize(resource)
        await tx.execute(
            "UPDATE resources SET state = ?, health = ?, meta = ?, "
            "next_available_at = ?, version = version + 1 WHERE pool = ? AND id = ?",
            (
                values["state"],
                values["health"],
                values["meta"],
                values["next_available_at"],
                pool,
                rid,
            ),
        )
        await insert_durable_event(
            tx, pool, event, rid=rid, data={"alive": alive, "error": error}, now=now
        )

    async def validate(
        self,
        rid: str,
        *,
        operator: str = "system",
    ) -> HealthReport:
        resource = await require_resource(self.ctx, rid)
        now = _now()
        state = resource.state
        if state is ResourceState.BANNED:
            raise BadState("banned resources must go through unban()")
        if state in (
            ResourceState.DRAINING,
            ResourceState.ARCHIVED,
            ResourceState.SUSPENDED,
            ResourceState.QUOTA_EXHAUSTED,
        ):
            raise BadState(f"cannot validate {state.value} resource")
        if state is ResourceState.ACTIVE:
            pass  # validate in place, no state change
        elif state in (ResourceState.NEW, ResourceState.IDLE):
            validating = ResourceMeta(resource.meta)
            validating.validate_started_at = now
            entered = await self.ctx.storage.set_state(
                self.ctx.name,
                rid,
                resource.version,
                expect_state=state,
                patch=ResourcePatch(
                    state=ResourceState.VALIDATING,
                    meta_patch=validating,
                ),
            )
            if not entered:
                # Raced with another validator; validate against current state.
                resource = await require_resource(self.ctx, rid)
            else:
                resource.state = ResourceState.VALIDATING
                await self.state.notify_state_changed(
                    rid, state, ResourceState.VALIDATING, "validate"
                )

        report: HealthReport
        async with self._sem:
            try:
                report = await self.ctx.adapter.validate_with_checks(resource)
            except Exception as exc:
                self.ctx.guard_error("validate", exc)
                report = HealthReport.fail(str(exc))
        self.ctx.bus.publish(
            "health_reported",
            self.ctx.name,
            rid=rid,
            data={
                "alive": report.alive,
                "latency_ms": report.latency_ms,
                "error": report.error,
            },
        )
        if report.alive:
            await self.on_ok(rid, report)
        else:
            await self.on_failure(
                rid,
                report.error or "validation failed",
                operator=operator,
                from_states={
                    ResourceState.VALIDATING,
                    ResourceState.ACTIVE,
                    ResourceState.IDLE,
                    ResourceState.NEW,
                },
            )
        return report

    async def validate_check(self, rid: str, check: str) -> HealthReport:
        """Run one named check in isolation; never writes health or state."""

        resource = await require_resource(self.ctx, rid)
        try:
            return cast(HealthReport, await self.ctx.adapter.run_validator(resource, check))
        except BadConfig:
            raise
        except Exception as exc:
            self.ctx.guard_error("validate_check", exc)
            return HealthReport.fail(str(exc))

    async def on_ok(self, rid: str, report: HealthReport) -> None:
        for _attempt in range(2):
            resource = await self.ctx.storage.get(self.ctx.name, rid)
            if resource is None or resource.state is ResourceState.DRAINING:
                return
            health = resource.health
            health.update(alive=True, latency_ms=report.latency_ms, now=_now())
            meta = ResourceMeta(resource.meta)
            meta.last_validated_at = health.last_checked_at
            meta.needs_validate = 0
            # A healthy check ends any auto-unban backoff cycle.
            meta.pop("unban_attempts", None)
            patch = ResourcePatch(
                state=(
                    ResourceState.IDLE
                    if resource.state is ResourceState.VALIDATING
                    else None
                ),
                health=health,
                meta_patch=meta,
            )
            ok = await self.state.apply_state(
                rid, patch, expect_state=resource.state, reason="validate_ok"
            )
            if ok:
                self.ctx.bus.publish("validate_ok", self.ctx.name, rid=rid)
                if self._serve_waiters is not None:
                    await self._serve_waiters()
                return

    async def on_failure(
        self,
        rid: str,
        reason: str,
        *,
        operator: str = "system",
        from_states: set[ResourceState] | None = None,
        site_failures: dict[str, SiteFailure] | None = None,
    ) -> None:
        for _attempt in range(3):
            resource = await self.ctx.storage.get(self.ctx.name, rid)
            if resource is None:
                return
            if from_states and resource.state not in from_states:
                return
            now = _now()
            health = resource.health
            health.update(alive=False, error=reason, now=now)
            policy = self.ctx.cfg.quarantine
            created = resource.created_at or now
            fail_count = health.consecutive_failures
            threshold = policy.threshold_for(created, now)
            meta = ResourceMeta(resource.meta)
            meta.last_failure_reason = reason
            if fail_count >= threshold:
                target = ResourceState.BANNED
                meta.banned_at = now
                meta.banned_reason = reason
                next_available_at = None
            else:
                target = ResourceState.QUARANTINED
                duration = policy.duration(fail_count)
                meta.quarantine_until = now + duration
                next_available_at = now + duration
            patch = ResourcePatch(
                state=target,
                health=health,
                next_available_at=next_available_at,
                meta_patch=meta,
                site_failures=site_failures,
            )
            ok = await self.state.apply_state(
                rid,
                patch,
                expect_state=resource.state,
                reason=f"validation failed: {reason}",
            )
            if ok:
                event = "banned" if target is ResourceState.BANNED else "quarantined"
                self.ctx.bus.publish(
                    event, self.ctx.name, rid=rid, data={"reason": reason}
                )
                if target is ResourceState.BANNED:
                    self.ctx.audit.record(
                        operator=operator,
                        action="ban",
                        pool=self.ctx.name,
                        rid=rid,
                        reason=reason,
                    )
                return
