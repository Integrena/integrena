"""Generic Layer-1 canonical entity catalog, records, detail, and orphan quality HTTP endpoints."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel

from authz import PlatformCapability
from http_api._entity_engine_helpers import DATA_RESOURCE_PREFIX
from http_api.auth import RequireCapability, resolve_resource_pii_visibility_mode
from http_api.entity_ports import (
    EntityCatalogProviderPort,
    EntityColumnDescriptorDto,
    EntityDescriptorDto,
    EntityRecordDetailResultDto,
    EntityRecordsFilterDto,
    EntityRecordsPageResultDto,
)
from http_api.errors import raise_http_for_domain_error
from http_api.host import get_api_host
from http_api.ports import AuthenticatedOperator, PiiVisibilityMode
from http_api.schemas import EntityColumnSchemaResponse, EntityRecordsResponse
from seedwork import JsonDict

router = APIRouter(prefix="/api/v1/data", tags=["data"])

_RESERVED_QUERY_KEYS: frozenset[str] = frozenset(
    {"q", "connection_id", "status", "limit", "offset"}
)


class DataEntityCatalogItemResponse(BaseModel):
    entity_key: str
    label: str
    canonical_entity_type: str
    primary_key: str
    storage_tier: str
    pii_protected: bool
    total_count: int
    columns: list[EntityColumnSchemaResponse]


class ListDataEntitiesResponse(BaseModel):
    entities: list[DataEntityCatalogItemResponse]


class OrphanQualityCheckResponse(BaseModel):
    check_key: str
    label: str
    source_entity_key: str
    target_entity_key: str
    orphan_count: int
    sample_keys: list[str]


class OrphanQualityResponse(BaseModel):
    total_orphan_count: int
    checks: list[OrphanQualityCheckResponse]


class EntityRecordDetailResponse(BaseModel):
    entity_key: str
    record_id: str
    pii_masked: bool
    columns: list[EntityColumnSchemaResponse]
    data: JsonDict
    lineage: JsonDict


def require_entity_catalog_provider(request: Request) -> EntityCatalogProviderPort:
    host = get_api_host(request)
    provider = host.module_extensions.entity_catalog_provider
    if provider is None:
        raise HTTPException(
            status_code=503,
            detail={
                "code": "OPS_STORE_UNAVAILABLE",
                "message": "Entity catalog provider is not configured on this API instance.",
                "remediation_hint": "Enable a module providing EntityCatalogProviderPort.",
            },
        )
    return provider


def serialize_entity_columns(
    columns: tuple[EntityColumnDescriptorDto, ...],
) -> list[EntityColumnSchemaResponse]:
    return [
        EntityColumnSchemaResponse(
            key=col.key,
            label=col.label,
            data_type=col.data_type,
            primary=col.primary,
            pii=col.pii,
            filterable=col.filterable,
            sortable=col.sortable,
            hidden_by_default=col.hidden_by_default,
        )
        for col in columns
    ]


def extract_extra_entity_filters(request: Request) -> dict[str, str]:
    return {
        key: value
        for key, value in request.query_params.items()
        if key not in _RESERVED_QUERY_KEYS and value.strip()
    }


async def resolve_entity_pii_mode(
    request: Request,
    *,
    operator: AuthenticatedOperator,
    spec: EntityDescriptorDto | None,
    record_id: str | None = None,
) -> PiiVisibilityMode:
    if spec is None or not spec.pii_protected:
        return PiiVisibilityMode.MASKED
    return await resolve_resource_pii_visibility_mode(
        request,
        operator=operator,
        resource_type=f"{DATA_RESOURCE_PREFIX}{spec.entity_key}",
        resource_id=record_id,
    )


def to_entity_records_response(page: EntityRecordsPageResultDto) -> EntityRecordsResponse:
    return EntityRecordsResponse(
        entity_key=page.spec.entity_key,
        label=page.spec.label,
        total_count=page.total_count,
        limit=page.limit,
        offset=page.offset,
        pii_masked=page.pii_masked,
        columns=serialize_entity_columns(page.spec.columns),
        rows=list(page.rows),
    )


def to_entity_detail_response(detail: EntityRecordDetailResultDto) -> EntityRecordDetailResponse:
    return EntityRecordDetailResponse(
        entity_key=detail.entity_key,
        record_id=detail.record_id,
        pii_masked=detail.pii_masked,
        columns=serialize_entity_columns(detail.columns),
        data=detail.data,
        lineage=detail.lineage,
    )


@router.get("/entities", response_model=ListDataEntitiesResponse)
async def list_data_entities(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="data")),
    ],
) -> ListDataEntitiesResponse:
    provider = require_entity_catalog_provider(request)
    res = await provider.list_entities()
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return ListDataEntitiesResponse(
        entities=[
            DataEntityCatalogItemResponse(
                entity_key=entry.spec.entity_key,
                label=entry.spec.label,
                canonical_entity_type=entry.spec.canonical_entity_type,
                primary_key=entry.spec.primary_key,
                storage_tier=entry.spec.storage_tier,
                pii_protected=entry.spec.pii_protected,
                total_count=entry.total_count,
                columns=serialize_entity_columns(entry.spec.columns),
            )
            for entry in res.unwrap()
        ]
    )


@router.get("/entities/{entity_key}/records", response_model=EntityRecordsResponse)
async def list_entity_records(
    request: Request,
    entity_key: str,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_VIEWER,
                resource_type="data",
                resource_id_param="entity_key",
            )
        ),
    ],
    q: Annotated[str | None, Query(max_length=256)] = None,
    connection_id: Annotated[str | None, Query(max_length=64)] = None,
    status: Annotated[str | None, Query(max_length=64)] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> EntityRecordsResponse:
    provider = require_entity_catalog_provider(request)
    spec = provider.resolve_entity_descriptor(entity_key)
    visibility_mode = await resolve_entity_pii_mode(request, operator=operator, spec=spec)
    res = await provider.list_entity_records(
        EntityRecordsFilterDto(
            entity_key=entity_key,
            query=q,
            connection_id=connection_id,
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
    "/entities/{entity_key}/records/{record_id}",
    response_model=EntityRecordDetailResponse,
)
async def get_entity_record_detail(
    request: Request,
    entity_key: str,
    record_id: str,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_VIEWER,
                resource_type="data",
                resource_id_param="record_id",
            )
        ),
    ],
) -> EntityRecordDetailResponse:
    provider = require_entity_catalog_provider(request)
    spec = provider.resolve_entity_descriptor(entity_key)
    visibility_mode = await resolve_entity_pii_mode(
        request, operator=operator, spec=spec, record_id=record_id
    )
    res = await provider.get_entity_record_detail(
        entity_key=entity_key,
        record_id=record_id,
        visibility_mode=visibility_mode,
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return to_entity_detail_response(res.unwrap())


@router.get("/quality/orphans", response_model=OrphanQualityResponse)
async def get_orphan_quality_report(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="data_quality")),
    ],
) -> OrphanQualityResponse:
    provider = require_entity_catalog_provider(request)
    res = await provider.get_orphan_quality_report()
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    report = res.unwrap()
    return OrphanQualityResponse(
        total_orphan_count=report.total_orphan_count,
        checks=[
            OrphanQualityCheckResponse(
                check_key=c.check_key,
                label=c.label,
                source_entity_key=c.source_entity_key,
                target_entity_key=c.target_entity_key,
                orphan_count=c.orphan_count,
                sample_keys=list(c.sample_keys),
            )
            for c in report.checks
        ],
    )


__all__ = [
    "EntityRecordDetailResponse",
    "extract_extra_entity_filters",
    "require_entity_catalog_provider",
    "resolve_entity_pii_mode",
    "router",
    "to_entity_detail_response",
    "to_entity_records_response",
]
