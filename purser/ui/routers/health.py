"""Health, readiness and metrics endpoints."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from starlette.responses import Response

from purser.control.readiness import ReadinessChecker
from purser.ui.context import UiContext


def build(ctx: UiContext) -> APIRouter:
    ps = ctx.ps
    router = APIRouter()
    readiness = ReadinessChecker(ps)

    @router.get("/healthz", response_model=None)
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @router.get("/readyz", response_model=None)
    async def readyz() -> JSONResponse:
        report = await readiness.check()
        return JSONResponse(
            content=report,
            status_code=200 if report["status"] == "ready" else 503,
        )

    @router.get("/metrics")
    async def metrics() -> Response:
        return Response(
            content=ps.metrics.render_prometheus(),
            media_type="text/plain; version=0.0.4",
        )

    @router.get("/metrics/snapshot", response_model=None)
    async def metrics_snapshot(request: Request) -> dict[str, Any]:
        ctx.require(request, write=False)
        return ps.metrics.snapshot()

    return router
