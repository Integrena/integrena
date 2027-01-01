"""Pure HTTP FastAPI Operations Cockpit API (zero background worker loops)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import replace

import structlog
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError
from starlette.types import ASGIApp, Receive, Scope, Send

from api._lifespan import build_production_lifespan
from api._observability_middleware import HttpObservabilityMiddleware
from api.ports import ApiRuntime
from api.routers import ALL_ROUTERS
from config import RuntimeSettings
from database import DatabaseError
from http_api.routers import MODULE_EXTENSION_ROUTERS, PLATFORM_OBSERVABILITY_ROUTERS
from notification.facade import NotifyBackendPort, bind_notify_backend
from observability import ObservabilityContainer
from runtime import (
    ModuleManifest,
    load_module_manifests,
)
from runtime.api import (
    ApiModuleExtensions,
    ApiModuleSpec,
    compose_api_module_catalog,
    mount_module_routers,
    resolve_api_modules,
)
from security import scrub_string_value

logger = structlog.get_logger(__name__)


class _NotifyBackendMiddleware:
    """Bind this app instance's stateless NotifyBackendPort per HTTP request ContextVar."""

    def __init__(self, app: ASGIApp) -> None:
        self._app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        app_obj = scope.get("app")
        backend: NotifyBackendPort | None = None
        if isinstance(app_obj, FastAPI):
            try:
                raw = app_obj.state.notify_backend
            except AttributeError:
                raw = None
            backend = raw
        if backend is None:
            await self._app(scope, receive, send)
            return
        with bind_notify_backend(backend):
            await self._app(scope, receive, send)


def _register_exception_handlers(app: FastAPI) -> None:
    @app.exception_handler(SQLAlchemyError)
    async def _handle_sqlalchemy_error(request: Request, exc: SQLAlchemyError) -> JSONResponse:
        logger.exception(
            "ops_api_sqlalchemy_error",
            path=request.url.path,
            error=scrub_string_value(str(exc)),
        )
        return JSONResponse(
            status_code=503,
            content={
                "detail": {
                    "code": "OPS_STORE_UNAVAILABLE",
                    "message": "Operational PostgreSQL database is temporarily unavailable.",
                    "remediation_hint": "Verify PostgreSQL connectivity and connection pool health.",
                }
            },
        )

    @app.exception_handler(DatabaseError)
    async def _handle_database_error(request: Request, exc: DatabaseError) -> JSONResponse:
        logger.exception(
            "ops_api_database_error",
            path=request.url.path,
            error=scrub_string_value(str(exc)),
        )
        return JSONResponse(
            status_code=503,
            content={
                "detail": {
                    "code": "OPS_STORE_UNAVAILABLE",
                    "message": "Operational PostgreSQL database encountered an error.",
                    "remediation_hint": "Verify PostgreSQL connectivity and query health.",
                }
            },
        )

    @app.exception_handler(TimeoutError)
    async def _handle_timeout_error(request: Request, exc: TimeoutError) -> JSONResponse:
        logger.exception(
            "ops_api_timeout_error",
            path=request.url.path,
            error=scrub_string_value(str(exc)),
        )
        return JSONResponse(
            status_code=503,
            content={
                "detail": {
                    "code": "UPSTREAM_TIMEOUT",
                    "message": "Operational backend timed out while serving the request.",
                    "remediation_hint": "Retry the request or inspect PostgreSQL/Temporal/IdP latency.",
                }
            },
        )


def _wire_app_shell(
    app: FastAPI,
    *,
    settings: RuntimeSettings,
    runtime: ApiRuntime,
    api_modules: Sequence[ApiModuleSpec],
    observability: ObservabilityContainer | None = None,
) -> FastAPI:
    """Attach shared state, ASGI middlewares, exception handlers, and routers."""
    app.state.settings = settings
    app.state.api_host = runtime
    app.state.notify_backend = None
    app.state.observability = observability or ObservabilityContainer.noop()
    app.add_middleware(_NotifyBackendMiddleware)
    app.add_middleware(HttpObservabilityMiddleware)
    _register_exception_handlers(app)

    for router in ALL_ROUTERS:
        app.include_router(router)
    for obs_router in PLATFORM_OBSERVABILITY_ROUTERS:
        app.include_router(obs_router)
    if runtime.resolved_module_catalog().entities:
        for ext_router in MODULE_EXTENSION_ROUTERS:
            app.include_router(ext_router)
    mount_module_routers(app, api_modules)
    return app


def create_app(
    settings: RuntimeSettings | None = None,
    *,
    runtime: ApiRuntime | None = None,
    manifests: Sequence[ModuleManifest] | None = None,
    api_modules: Sequence[ApiModuleSpec] | None = None,
    module_extensions: ApiModuleExtensions | None = None,
    observability: ObservabilityContainer | None = None,
) -> FastAPI:
    """Build the pure HTTP Operations Cockpit FastAPI application.

    Strict API/Worker Decoupling: zero background pollers, queue consumers, or Temporal
    worker loops are ever started in FastAPI lifespan. Protected /api/v1/* endpoints fail
    closed with HTTP 503 when ``runtime`` or ``runtime.authz_runtime`` is not wired.
    """
    resolved = settings or RuntimeSettings.from_env()
    if runtime is not None and runtime.module_catalog is not None:
        if manifests is not None:
            raise ValueError(
                "Cannot pass both 'manifests' and a 'runtime' that already defines 'module_catalog'."
            )
        module_catalog = runtime.module_catalog
        resolved_manifests = (
            load_module_manifests(module_catalog.module_names)
            if api_modules is None and module_catalog.module_names
            else ()
        )
        hydrated_runtime = runtime
    else:
        resolved_manifests = (
            tuple(manifests)
            if manifests is not None
            else load_module_manifests(resolved.enabled_modules)
        )
        module_catalog = compose_api_module_catalog(resolved_manifests)
        if runtime is None:
            hydrated_runtime = ApiRuntime(
                authz_runtime=None,
                module_catalog=module_catalog,
            )
        else:
            hydrated_runtime = replace(runtime, module_catalog=module_catalog)

    if module_extensions is not None:
        hydrated_runtime = replace(hydrated_runtime, module_extensions=module_extensions)

    resolved_api_modules = (
        tuple(api_modules) if api_modules is not None else resolve_api_modules(resolved_manifests)
    )

    app = FastAPI(
        title=module_catalog.api_title,
        version="0.1.0",
    )
    return _wire_app_shell(
        app,
        settings=resolved,
        runtime=hydrated_runtime,
        api_modules=resolved_api_modules,
        observability=observability,
    )


def create_production_app(
    settings: RuntimeSettings | None = None,
    *,
    manifests: Sequence[ModuleManifest] | None = None,
    api_modules: Sequence[ApiModuleSpec] | None = None,
) -> FastAPI:
    """Production Composition Root wiring pure HTTP clients, DB pool, and Local PDP via lifespan."""
    resolved = settings or RuntimeSettings.from_env()
    resolved_manifests = (
        tuple(manifests)
        if manifests is not None
        else load_module_manifests(resolved.enabled_modules)
    )
    module_catalog = compose_api_module_catalog(resolved_manifests)
    resolved_api_modules = (
        tuple(api_modules) if api_modules is not None else resolve_api_modules(resolved_manifests)
    )

    app = FastAPI(
        title=module_catalog.api_title,
        version="0.1.0",
        lifespan=build_production_lifespan(
            resolved=resolved,
            resolved_api_modules=resolved_api_modules,
            module_catalog=module_catalog,
            resolved_manifests=resolved_manifests,
        ),
    )
    return _wire_app_shell(
        app,
        settings=resolved,
        runtime=ApiRuntime(authz_runtime=None, module_catalog=module_catalog),
        api_modules=resolved_api_modules,
    )
