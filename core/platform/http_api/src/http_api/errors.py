"""HTTP error translation mapping typed DomainError categories to FastAPI HTTPException."""

from __future__ import annotations

import math
from typing import NoReturn

import structlog
from fastapi import HTTPException, Request

from http_api.host import ApiHostServices, get_api_host
from http_api.ports import PlatformOpsStorePort
from runtime._api_endpoint_contracts import (
    http_status_for_error_category as http_status_for_error_category,
)
from security import scrub_string_value
from seedwork import DomainError, TransientError

logger = structlog.get_logger(__name__)


def raise_http_for_domain_error(err: DomainError) -> NoReturn:
    """Translate a typed DomainError into an RFC-style FastAPI HTTPException in O(1)."""
    status_code = http_status_for_error_category(err.category)
    headers: dict[str, str] = {}
    if status_code == 401:
        headers["WWW-Authenticate"] = "Bearer"
    if err.retry_after_seconds is not None:
        headers["Retry-After"] = str(max(1, math.ceil(err.retry_after_seconds)))

    if status_code >= 500:
        logger.error(
            "api_domain_server_error",
            error_code=err.code,
            error_category=err.category.value,
            status_code=status_code,
            retryable=err.retryable,
            message=scrub_string_value(err.message),
        )

    if status_code == 500:
        client_message = "An internal server error occurred."
        client_hint = "Inspect Operations API structured logs or contact platform support."
    else:
        client_message = scrub_string_value(err.message)
        client_hint = scrub_string_value(err.remediation_hint)

    raise HTTPException(
        status_code=status_code,
        detail={
            "code": err.code,
            "message": client_message,
            "remediation_hint": client_hint,
        },
        headers=headers or None,
    )


def require_platform_ops_store(host: ApiHostServices) -> PlatformOpsStorePort:
    """Ensure PlatformOpsStorePort is attached to ApiHostServices or fail closed with HTTP 503."""
    if host.platform_ops_store is None:
        logger.error("platform_ops_store_unconfigured")
        raise_http_for_domain_error(
            TransientError(
                code="OPS_STORE_UNAVAILABLE",
                message="Operational database store is not configured on ApiHostServices.",
                remediation_hint="Attach PlatformOpsStorePort to app.state.api_host at startup.",
            )
        )
    return host.platform_ops_store


def require_host_platform_ops_store(request: Request) -> PlatformOpsStorePort:
    """Resolve PlatformOpsStorePort from app.state.api_host or fail closed with HTTP 503."""
    return require_platform_ops_store(get_api_host(request))


def require_state_dependency[TDep](
    dependency: TDep | None,
    *,
    code: str = "OPS_STORE_UNAVAILABLE",
    message: str = "Operational database store is not configured.",
    remediation_hint: str = "Verify INTEGRENA_DATABASE_URL and API startup wiring.",
) -> TDep:
    """Ensure a typed dependency on module state is configured or fail closed with HTTP 503."""
    if dependency is None:
        raise HTTPException(
            status_code=503,
            detail={
                "code": code,
                "message": message,
                "remediation_hint": remediation_hint,
            },
        )
    return dependency
