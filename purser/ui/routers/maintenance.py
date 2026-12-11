"""Events, batches, validation jobs, drain, maintenance and recall."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from typing import Any, cast

from fastapi import APIRouter, Body, HTTPException, Request
from fastapi.responses import StreamingResponse

from purser.control.contracts import CONTROL_PROTOCOL_VERSION
from purser.control.reporting import (
    EventService,
    control_plane_enabled,
)
from purser.control.validation_store import ValidationStore
from purser.core.events import EventCursorGap, parse_last_event_id
from purser.core.state import ResourceState
from purser.core.views import ValidateJobCancelView, ValidateJobView
from purser.errors import PurserError
from purser.ui._helpers import http_purser_error, state_value
from purser.ui.context import UiContext


def build(ctx: UiContext) -> APIRouter:
    ps = ctx.ps
    router = APIRouter()

    def cursor_gap(exc: EventCursorGap) -> HTTPException:
        return HTTPException(
            status_code=410,
            detail={
                "detail": "event cursor gap",
                "code": "event_cursor_gap",
                "retryable": False,
                "after_seq": exc.after_seq,
                "oldest_seq": exc.oldest_seq,
                "latest_seq": exc.latest_seq,
                "resume_from": max(0, exc.oldest_seq - 1),
            },
        )

    def event_service(pool: Any) -> EventService:
        return EventService(pool.storage, pool._coordination)

    @router.get("/pools/{pool_name}/events")
    async def stream_events(
        request: Request, pool_name: str, after_seq: int = 0
    ) -> StreamingResponse:
        ctx.require(request, write=False)
        pool = await ctx.pool_of(pool_name)
        if await control_plane_enabled(pool.storage, pool_name):
            try:
                last = parse_last_event_id(
                    request.headers.get("last-event-id"), default=after_seq
                )
            except ValueError as exc:
                raise HTTPException(status_code=422, detail=str(exc)) from exc
            service = event_service(pool)
            try:
                # Check before sending 200 so an already-expired cursor gets a
                # real HTTP 410 rather than an error hidden inside SSE data.
                await service.history(pool_name, after_seq=last, limit=1)
            except EventCursorGap as exc:
                raise cursor_gap(exc) from exc

            async def gen() -> AsyncIterator[str]:
                async for chunk in service.stream(
                    pool_name,
                    after_seq=last,
                    disconnected=request.is_disconnected,
                ):
                    yield chunk

            return StreamingResponse(
                gen(),
                media_type="text/event-stream",
                headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
            )

        async def local_gen() -> AsyncIterator[str]:
            last = after_seq
            try:
                last = parse_last_event_id(
                    request.headers.get("last-event-id"), default=after_seq
                )
            except ValueError:
                last = after_seq
            while True:
                for event in pool.bus.history(last, limit=1000):
                    last = event.seq
                    yield (
                        f"id: {event.seq}\n"
                        f"data: {json.dumps(event.to_dict(), ensure_ascii=False)}\n\n"
                    )
                if await request.is_disconnected():
                    break
                await asyncio.sleep(0.5)

        return StreamingResponse(local_gen(), media_type="text/event-stream")

    @router.get("/pools/{pool_name}/events/history", response_model=None)
    async def event_history(
        request: Request,
        pool_name: str,
        after_seq: int = 0,
        type: str | None = None,
        rid: str | None = None,
        limit: int = 200,
    ) -> dict[str, Any]:
        """Replayable event log for clients that cannot hold an SSE stream
        (``EventSource`` cannot attach an Authorization header)."""

        ctx.require(request, write=False)
        pool = await ctx.pool_of(pool_name)
        if after_seq < 0:
            raise HTTPException(status_code=422, detail="after_seq must be >= 0")
        if limit < 1 or limit > 1000:
            raise HTTPException(status_code=422, detail="limit must be in 1..1000")
        kinds = (
            {part.strip() for part in type.split(",") if part.strip()} if type else None
        )
        if await control_plane_enabled(pool.storage, pool_name):
            try:
                return await event_service(pool).history(
                    pool_name,
                    after_seq=after_seq,
                    limit=limit,
                    types=kinds,
                    rid=rid,
                )
            except EventCursorGap as exc:
                raise cursor_gap(exc) from exc
        # Scan the whole retained ring before slicing so filters cannot starve
        # this pool's replay window.
        events = [
            event.to_dict()
            for event in pool.bus.history(after_seq, limit=pool.bus.maxsize)
            if (kinds is None or event.type in kinds)
            and (rid is None or event.rid == rid)
        ][:limit]
        return {
            "events": events,
            "cursor": events[-1]["seq"] if events else after_seq,
        }

    def global_cursor(raw: str | None) -> dict[str, dict[str, int]]:
        if not raw:
            return {}
        try:
            parsed = json.loads(raw)
            if not isinstance(parsed, dict):
                raise ValueError
            if set(parsed) == {"version", "pools"}:
                if parsed["version"] != 1 or not isinstance(parsed["pools"], dict):
                    raise ValueError
                parsed = parsed["pools"]
            out: dict[str, dict[str, int]] = {}
            for name, value in parsed.items():
                if not isinstance(name, str) or not isinstance(value, dict):
                    raise ValueError
                version = int(value["v"])
                seq = int(value["seq"])
                if version not in (1, 2) or seq < 0:
                    raise ValueError
                out[name] = {"v": version, "seq": seq}
            return out
        except (ValueError, TypeError, KeyError, json.JSONDecodeError) as exc:
            raise HTTPException(status_code=422, detail="invalid cursor") from exc

    async def global_history(
        cursors: dict[str, dict[str, int]], limit: int
    ) -> dict[str, Any]:
        if limit < 1 or limit > 1000:
            raise HTTPException(status_code=422, detail="limit must be in 1..1000")
        events: list[dict[str, Any]] = []
        updated = dict(cursors)
        for name, pool in ps.pools.items():
            cursor = cursors.get(name, {"v": 0, "seq": 0})
            durable = await control_plane_enabled(pool.storage, name)
            version = CONTROL_PROTOCOL_VERSION if durable else 1
            if cursor["v"] not in (0, version):
                raise HTTPException(
                    status_code=410,
                    detail={
                        "detail": "pool event version changed",
                        "code": "event_cursor_gap",
                        "retryable": False,
                        "pool": name,
                        "after_seq": cursor["seq"],
                        "oldest_seq": 0,
                        "latest_seq": 0,
                        "resume_from": 0,
                    },
                )
            try:
                if durable:
                    page = await event_service(pool).history(
                        name, after_seq=cursor["seq"], limit=limit
                    )
                    batch = page["events"]
                else:
                    batch = [
                        event.to_dict()
                        for event in pool.bus.history(
                            cursor["seq"], limit=limit
                        )
                    ]
            except EventCursorGap as exc:
                raise cursor_gap(exc) from exc
            for event in batch:
                events.append({"pool": name, "event_version": version, **event})
        events.sort(key=lambda item: float(item.get("ts") or item.get("timestamp") or 0))
        selected = events[:limit]
        for event in selected:
            name = event["pool"]
            updated[name] = {
                "v": event["event_version"],
                "seq": int(event["seq"]),
            }
        return {
            "events": selected,
            "cursor": {"version": 1, "pools": updated},
        }

    @router.get("/events/history", response_model=None)
    async def global_event_history(
        request: Request,
        cursor: str | None = None,
        limit: int = 200,
    ) -> dict[str, Any]:
        ctx.require(request, write=False)
        return await global_history(global_cursor(cursor), limit)

    @router.get("/events")
    async def global_events(request: Request) -> StreamingResponse:
        ctx.require(request, write=False)
        cursors = global_cursor(
            request.query_params.get("cursor")
            or request.headers.get("last-event-id")
        )
        await global_history(cursors, 1)

        async def gen() -> AsyncIterator[str]:
            nonlocal cursors
            while True:
                result = await global_history(cursors, 1000)
                for event in result["events"]:
                    name = event["pool"]
                    version = event["event_version"]
                    cursors = dict(cursors)
                    cursors[name] = {"v": version, "seq": int(event["seq"])}
                    yield (
                        "id: "
                        f"{json.dumps({'version': 1, 'pools': cursors}, separators=(',', ':'))}\n"
                        f"data: {json.dumps(event, ensure_ascii=False)}\n\n"
                    )
                if await request.is_disconnected():
                    break
                await asyncio.sleep(0.5)

        return StreamingResponse(
            gen(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    @router.get("/pools/{pool_name}/batches", response_model=None)
    async def list_batches(request: Request, pool_name: str) -> dict[str, Any]:
        ctx.require(request, write=False)
        return {"batches": await (await ctx.pool_of(pool_name)).batches()}

    def validation_store(pool: Any) -> ValidationStore:
        return ValidationStore(pool.storage)

    @router.get("/pools/{pool_name}/validate-jobs", response_model=None)
    async def list_validate_jobs(
        request: Request, pool_name: str
    ) -> dict[str, Any]:
        ctx.require(request, write=False)
        pool = await ctx.pool_of(pool_name)
        if await control_plane_enabled(pool.storage, pool_name):
            return {
                "jobs": await validation_store(pool).list_jobs(
                    pool_name, include_items=False
                )
            }
        return {"jobs": pool.validate_jobs()}

    @router.get("/pools/{pool_name}/validate-jobs/{job_id}", response_model=None)
    async def get_validate_job(
        request: Request, pool_name: str, job_id: str
    ) -> dict[str, Any] | ValidateJobView:
        ctx.require(request, write=False)
        pool = await ctx.pool_of(pool_name)
        job: ValidateJobView | None
        if await control_plane_enabled(pool.storage, pool_name):
            job = cast(
                ValidateJobView | None,
                await validation_store(pool).get_job(pool_name, job_id),
            )
        else:
            job = pool.validate_job(job_id)
        if job is None:
            raise HTTPException(
                status_code=404, detail=f"validate job {job_id!r} not found"
            )
        return job

    @router.post(
        "/pools/{pool_name}/validate-jobs/{job_id}/cancel", response_model=None
    )
    async def cancel_validate_job(
        request: Request, pool_name: str, job_id: str
    ) -> dict[str, Any]:
        operator, _ = ctx.require(request, write=True)
        pool = await ctx.pool_of(pool_name)
        job: ValidateJobCancelView | None
        if await control_plane_enabled(pool.storage, pool_name):
            job = cast(
                ValidateJobCancelView | None,
                await validation_store(pool).cancel_job(pool_name, job_id),
            )
        else:
            job = pool.cancel_validate_job(job_id)
        if job is None:
            raise HTTPException(
                status_code=404, detail=f"validate job {job_id!r} not found"
            )
        ps.audit.record(
            operator=operator,
            action="cancel_validate_job",
            pool=pool_name,
            detail={"job_id": job_id, "cancelled": job["cancelled"]},
        )
        return {"ok": True, **job}

    @router.post("/pools/{pool_name}/drain", response_model=None)
    async def drain_pool(
        request: Request,
        pool_name: str,
        body: dict[str, Any] | None = Body(None),  # noqa: B008
    ) -> dict[str, Any]:
        operator, _ = ctx.require(request, write=True)
        pool = await ctx.pool_of(pool_name)
        body = body or {}
        reason = body.get("reason") or "api drain pool"
        raw_states = body.get("states")
        if raw_states is None:
            states = {
                ResourceState.IDLE,
                ResourceState.ACTIVE,
                ResourceState.FULL,
            }
        else:
            if not isinstance(raw_states, (list, tuple, set)):
                raise HTTPException(status_code=422, detail="states must be a list")
            states = {state_value(value) for value in raw_states}
        drained: list[str] = []
        errors: list[dict[str, Any]] = []
        async for resource in pool.iter_resources(states=states):
            try:
                await pool.admin.drain(resource.id, operator=operator, reason=reason)
                drained.append(resource.id)
            except PurserError as exc:
                errors.append({"rid": resource.id, "error": str(exc)})
        return {
            "ok": True,
            "drained": len(drained),
            "resources": drained,
            "states": sorted(state.value for state in states),
            "errors": errors,
        }

    @router.post("/pools/{pool_name}/maintenance/{task}", response_model=None)
    async def maintain(
        request: Request, pool_name: str, task: str
    ) -> dict[str, Any]:
        operator, _ = ctx.require(request, write=True)
        pool = await ctx.pool_of(pool_name)
        try:
            result = await pool.admin.maintain(task)
        except PurserError as exc:
            raise http_purser_error(exc) from exc
        ps.audit.record(
            operator=operator,
            action="maintenance",
            pool=pool_name,
            detail={"task": task, "result": result},
        )
        return {"ok": True, "task": task, "result": result}

    @router.post("/pools/{pool_name}/recall", response_model=None)
    async def recall(
        request: Request,
        pool_name: str,
        body: dict[str, Any] = Body(...),  # noqa: B008
    ) -> dict[str, Any]:
        operator, _ = ctx.require(request, write=True)
        pool = await ctx.pool_of(pool_name)
        batch_id = body.get("batch_id")
        if not isinstance(batch_id, str) or not batch_id:
            raise HTTPException(
                status_code=422, detail="batch_id must be a non-empty string"
            )
        try:
            return await pool.admin.recall(
                batch_id,
                action=body.get("action", "requalify"),
                operator=operator,
                reason=body.get("reason") or "api recall",
            )
        except PurserError as exc:
            raise http_purser_error(exc) from exc

    return router
