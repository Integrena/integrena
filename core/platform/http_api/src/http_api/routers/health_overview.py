"""Generic Layer-1 24-hour operational health overview HTTP endpoint."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Request

from authz import PlatformCapability
from http_api.auth import RequireCapability
from http_api.errors import raise_http_for_domain_error
from http_api.host import get_api_host, get_runtime_settings
from http_api.ports import AuthenticatedOperator
from seedwork import JsonDict

router = APIRouter(tags=["health"])


@router.get("/api/v1/health/overview", response_model=JsonDict)
async def get_health_overview(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="health_overview")),
    ],
) -> JsonDict:
    """Return 24-hour platform-owned operational health KPIs (works in platform-only mode)."""
    host = get_api_host(request)
    service = host.health_overview_service
    if service is None:
        raise HTTPException(
            status_code=503,
            detail={
                "code": "OPS_STORE_UNAVAILABLE",
                "message": "Platform health overview service is not initialized on this API instance.",
                "remediation_hint": "Verify PostgreSQL connectivity and API lifespan initialization.",
            },
        )
    settings = get_runtime_settings(request)
    res = await service.get_health_overview(
        instance_id=settings.instance_id,
        env=settings.env.value,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return res.unwrap()


__all__ = ["router"]
