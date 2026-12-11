"""FastAPI service: REST API, SSE events, health endpoints."""

from __future__ import annotations

import contextlib
import ipaddress
import logging
import os
from collections.abc import AsyncIterator
from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from purser import Purser, __version__
from purser.ui import routers
from purser.ui._helpers import ApiError
from purser.ui.context import UiContext
from purser.ui.persistence import POOLS_FILE_ENV, load_pools, save_pools

__all__ = ["POOLS_FILE_ENV", "build_purser", "create_app", "load_pools", "save_pools", "serve"]

_ROUTER_BUILDERS = (
    routers.health.build,
    routers.meta.build,
    routers.pools.build,
    routers.resources.build,
    routers.resource_actions.build,
    routers.leases.build,
    routers.maintenance.build,
)
_PUBLIC_PATHS = frozenset({"/healthz", "/readyz"})
_LOGGER = logging.getLogger(__name__)


class _AuthenticationMiddleware:
    def __init__(self, app: Any, ctx: UiContext) -> None:
        self.app = app
        self.ctx = ctx

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] != "http" or scope.get("path") in _PUBLIC_PATHS:
            await self.app(scope, receive, send)
            return
        role = self.ctx.role(Request(scope))
        if role is None:
            response = JSONResponse(
                status_code=401,
                content={
                    "detail": "invalid or missing API key",
                    "code": "unauthorized",
                    "retryable": False,
                },
                headers={"WWW-Authenticate": "Bearer"},
            )
            await response(scope, receive, send)
            return
        scope.setdefault("state", {})["purser_role"] = role
        await self.app(scope, receive, send)


def build_purser(
    *,
    storage: str | None = None,
    sqlite_path: str | None = None,
    coordination: str | None = None,
    redis_url: str | None = None,
    mysql_url: str | None = None,
    audit_path: str | None = None,
) -> Purser:
    """Build the service instance from env vars, with explicit overrides.

    Recognised env vars: ``PURSER_STORAGE``, ``PURSER_SQLITE_PATH``,
    ``PURSER_COORDINATION``, ``PURSER_REDIS_URL``, ``PURSER_MYSQL_URL`` and
    ``PURSER_AUDIT_PATH``.  ``PURSER_REDIS_URL`` alone does not switch the
    coordination plane; set ``PURSER_COORDINATION=redis`` as well.
    """

    options: dict[str, Any] = {}
    for key, value, env in (
        ("storage", storage, "PURSER_STORAGE"),
        ("sqlite_path", sqlite_path, "PURSER_SQLITE_PATH"),
        ("coordination", coordination, "PURSER_COORDINATION"),
        ("redis_url", redis_url, "PURSER_REDIS_URL"),
        ("mysql_url", mysql_url, "PURSER_MYSQL_URL"),
        ("audit_path", audit_path, "PURSER_AUDIT_PATH"),
    ):
        resolved = value if value is not None else os.environ.get(env)
        if resolved:
            options[key] = resolved
    return Purser(**options)


def create_app(
    purser: Purser | None = None,
    *,
    api_key: str | None = None,
    readonly_key: str | None = None,
) -> FastAPI:
    ps = purser or build_purser()
    api_key = (api_key if api_key is not None else os.environ.get("PURSER_API_KEY")) or None
    readonly_key = (
        readonly_key
        if readonly_key is not None
        else os.environ.get("PURSER_READONLY_KEY")
    ) or None

    @contextlib.asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        await load_pools(ps)
        await ps.start()
        yield
        await ps.close()

    app = FastAPI(title="Purser", version=__version__, lifespan=lifespan)
    app.state.purser = ps

    @app.exception_handler(ApiError)
    async def api_error(_request: Request, exc: ApiError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content={
                "detail": exc.detail,
                "code": exc.code,
                "retryable": exc.retryable,
            },
            headers=exc.headers,
        )

    @app.exception_handler(StarletteHTTPException)
    async def http_error(
        _request: Request, exc: StarletteHTTPException
    ) -> JSONResponse:
        codes = {
            400: "bad_request",
            401: "unauthorized",
            403: "forbidden",
            404: "not_found",
            405: "method_not_allowed",
            409: "conflict",
            422: "validation_error",
        }
        return JSONResponse(
            status_code=exc.status_code,
            content={
                "detail": exc.detail,
                "code": codes.get(exc.status_code, "http_error"),
                "retryable": False,
            },
            headers=exc.headers,
        )

    @app.exception_handler(RequestValidationError)
    async def validation_error(
        _request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=422,
            content={
                "detail": exc.errors(),
                "code": "validation_error",
                "retryable": False,
            },
        )

    ctx = UiContext(ps, api_key=api_key, readonly_key=readonly_key)
    app.state.auth_context = ctx
    app.add_middleware(_AuthenticationMiddleware, ctx=ctx)
    # include_router() keeps a lazy ``_IncludedRouter`` entry in ``app.routes``
    # (FastAPI 0.162+), so the flat route table disappears from introspection;
    # extend the list directly to keep routes visible in registration order.
    for build in _ROUTER_BUILDERS:
        app.router.routes.extend(build(ctx).routes)
    return app


def serve(
    host: str = "127.0.0.1",
    port: int = 8000,
    *,
    storage: str | None = None,
    sqlite_path: str | None = None,
    coordination: str | None = None,
    redis_url: str | None = None,
    mysql_url: str | None = None,
    audit_path: str | None = None,
) -> None:
    import uvicorn

    ps = build_purser(
        storage=storage,
        sqlite_path=sqlite_path,
        coordination=coordination,
        redis_url=redis_url,
        mysql_url=mysql_url,
        audit_path=audit_path,
    )
    app = create_app(ps)
    ctx = app.state.auth_context
    try:
        local_host = ipaddress.ip_address(host).is_loopback
    except ValueError:
        local_host = host == "localhost"
    if not local_host and ctx.api_key is None and ctx.readonly_key is None:
        _LOGGER.warning(
            "Purser is listening on %s without API keys; only loopback clients "
            "have anonymous admin access",
            host,
        )
    uvicorn.run(app, host=host, port=port)
