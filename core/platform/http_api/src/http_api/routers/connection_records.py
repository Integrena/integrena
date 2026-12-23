"""Generic Layer-1 connection-scoped canonical entity record & detail HTTP endpoints."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request

from authz import PlatformCapability
from http_api.auth import RequireCapability
from http_api.entity_ports import ConnectionEntityRecordsFilterDto
from http_api.errors import raise_http_for_domain_error
from http_api.ports import AuthenticatedOperator
from http_api.routers.entities import (
    EntityRecordDetailResponse,
    extract_extra_entity_filters,
    require_entity_catalog_provider,
    resolve_entity_pii_mode,
    to_entity_detail_response,
    to_entity_records_response,
)
from http_api.schemas import EntityRecordsResponse

router = APIRouter(prefix="/api/v1/connections", tags=["connections"])


@router.get(
    "/{connection_id}/entities/{entity_id}/records",
    response_model=EntityRecordsResponse,
)
async def list_connection_entity_records(
    request: Request,
    connection_id: str,
    entity_id: str,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_VIEWER,
                resource_type="connection",
                resource_id_param="connection_id",
            )
        ),
    ],
    q: Annotated[str | None, Query(max_length=256)] = None,
    status: Annotated[str | None, Query(max_length=64)] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> EntityRecordsResponse:
    provider = require_entity_catalog_provider(request)
    spec_res = await provider.resolve_connection_entity_descriptor(
        connection_id=connection_id, entity_id=entity_id
    )
    if spec_res.is_err:
        raise_http_for_domain_error(spec_res.unwrap_err())
    visibility_mode = await resolve_entity_pii_mode(
        request, operator=operator, spec=spec_res.unwrap()
    )
    res = await provider.list_connection_entity_records(
        ConnectionEntityRecordsFilterDto(
            connection_id=connection_id,
            entity_id=entity_id,
            query=q,
            status=status,
            extra_filters=extract_extra_entity_filters(request),
            limit=limit,
            offset=offset,
            visibility_mode=visibility_mode,
        ),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return to_entity_records_response(res.unwrap())


@router.get(
    "/{connection_id}/entities/{entity_id}/records/{record_id}",
    response_model=EntityRecordDetailResponse,
)
async def get_connection_entity_record_detail(
    request: Request,
    connection_id: str,
    entity_id: str,
    record_id: str,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_VIEWER,
                resource_type="connection",
                resource_id_param="connection_id",
            )
        ),
    ],
) -> EntityRecordDetailResponse:
    provider = require_entity_catalog_provider(request)
    spec_res = await provider.resolve_connection_entity_descriptor(
        connection_id=connection_id, entity_id=entity_id
    )
    if spec_res.is_err:
        raise_http_for_domain_error(spec_res.unwrap_err())
    visibility_mode = await resolve_entity_pii_mode(
        request, operator=operator, spec=spec_res.unwrap(), record_id=record_id
    )
    res = await provider.get_connection_entity_record_detail(
        connection_id=connection_id,
        entity_id=entity_id,
        record_id=record_id,
        visibility_mode=visibility_mode,
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return to_entity_detail_response(res.unwrap())


__all__ = ["router"]
