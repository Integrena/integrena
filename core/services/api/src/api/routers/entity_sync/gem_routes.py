"""Layer-1 FastAPI router for generic Global Entity Map (GEM) Explorer & Match/Merge."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request

from api.routers.entity_sync._schemas import (
    EntityGroupDetailResponse,
    GemSearchListResponse,
    MergeEntityGroupsRequest,
    MergeEntityGroupsResponse,
    compute_entity_field_diffs,
    to_entity_app_row_response,
    to_gem_entry_response,
)
from api.runtime import get_api_runtime, require_ops_store
from audit import append_operator_audit
from authz import PlatformCapability
from entity_map import GemSyncStatus
from entity_sync import (
    EntityMatchMergeService,
    EntitySyncAuditAction,
    EntitySyncErrorCode,
    PiiMaskers,
)
from http_api import (
    AuthenticatedOperator,
    PiiVisibilityMode,
    RequireCapability,
    mask_address,
    mask_email,
    mask_name,
    mask_phone,
    raise_http_for_domain_error,
    require_state_dependency,
    resolve_resource_pii_visibility_mode,
    utc_now,
)
from seedwork import TRACE_ID_PREFIX, NotFoundError, ValidationError, generate_id

router = APIRouter(tags=["entity-sync"])

_GEM_RESOURCE = "entity_map"
_API_PII_MASKERS = PiiMaskers(
    mask_name=mask_name,
    mask_email=mask_email,
    mask_phone=mask_phone,
    mask_address=mask_address,
)

_VIEWER_GEM_DEP = Depends(
    RequireCapability(PlatformCapability.OPS_VIEWER, resource_type=_GEM_RESOURCE)
)
_VIEWER_GROUP_DEP = Depends(
    RequireCapability(
        PlatformCapability.OPS_VIEWER,
        resource_type=_GEM_RESOURCE,
        resource_id_param="group_id",
    )
)
_OPERATOR_GEM_DEP = Depends(
    RequireCapability(PlatformCapability.OPS_OPERATOR, resource_type=_GEM_RESOURCE)
)


@router.get("/api/v1/entity-map/groups/{group_id}", response_model=EntityGroupDetailResponse)
async def get_entity_group_detail(
    group_id: str,
    request: Request,
    operator: Annotated[AuthenticatedOperator, _VIEWER_GROUP_DEP],
    entity_type: str = Query(..., min_length=2, max_length=64),
) -> EntityGroupDetailResponse:
    """Inspect all connected app rows, GEM crosswalk status, and field diffs for one group."""
    runtime = get_api_runtime(request)
    gem_repo = require_state_dependency(
        runtime.gem_repo, message="entity_map repository unavailable"
    )
    clean_type = entity_type.strip().upper()
    adapter = runtime.syncable_entities.get(clean_type)
    if adapter is None:
        raise_http_for_domain_error(
            ValidationError(
                code=EntitySyncErrorCode.UNSUPPORTED_ENTITY_TYPE.value,
                message=f"Entity type '{clean_type}' is not enabled on this cell.",
                remediation_hint="Provide an enabled canonical entity_type.",
            )
        )

    # Audit-first fail-closed PII guard BEFORE any PII-bearing DB reads
    masked = False
    if adapter.contains_pii:
        pii_mode = await resolve_resource_pii_visibility_mode(
            request=request,
            operator=operator,
            resource_type=_GEM_RESOURCE,
            resource_id=group_id,
        )
        if pii_mode is PiiVisibilityMode.UNMASKED:
            ops_store = require_ops_store(runtime)
            audit_res = await append_operator_audit(
                ops_store,
                operator=operator,
                action=EntitySyncAuditAction.ENTITY_MAP_PII_READ.value,
                resource_type=_GEM_RESOURCE,
                resource_id=group_id,
                reason="Customer support cross-app entity inspection",
                now=utc_now(),
            )
            if audit_res.is_err:
                raise_http_for_domain_error(audit_res.unwrap_err())
        masked = pii_mode is not PiiVisibilityMode.UNMASKED

    entries = list(await gem_repo.list_by_group(entity_type=clean_type, group_id=group_id))
    if not entries:
        raise_http_for_domain_error(
            NotFoundError(
                code=EntitySyncErrorCode.ENTITY_GROUP_NOT_FOUND.value,
                message=f"Entity group '{group_id}' was not found.",
                remediation_hint="Search by natural key or external ID to locate a valid group_id.",
            )
        )

    records = list(await adapter.list_by_group(group_id))
    app_rows = [
        to_entity_app_row_response(
            adapter.serialize_app_row(rec, masked=masked, maskers=_API_PII_MASKERS)
        )
        for rec in records
    ]
    return EntityGroupDetailResponse(
        group_id=group_id,
        entity_type=entries[0].entity_type,
        natural_key=entries[0].natural_key,
        gem_entries=[to_gem_entry_response(e) for e in entries],
        app_records=app_rows,
        field_diffs=compute_entity_field_diffs(app_rows),
    )


@router.get("/api/v1/entity-map/search", response_model=GemSearchListResponse)
async def search_entity_map(
    request: Request,
    _operator: Annotated[AuthenticatedOperator, _VIEWER_GEM_DEP],
    q: str = Query(default="", max_length=160),
    entity_type: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
) -> GemSearchListResponse:
    """Search GEM crosswalk rows by natural key, external ID, or group ID."""
    runtime = get_api_runtime(request)
    gem_repo = require_state_dependency(
        runtime.gem_repo, message="entity_map repository unavailable"
    )
    rows = await gem_repo.search(query=q, entity_type=entity_type, limit=limit)
    return GemSearchListResponse(
        items=[to_gem_entry_response(r) for r in rows],
        total_count=len(rows),
    )


@router.get("/api/v1/entity-map/failures", response_model=GemSearchListResponse)
async def list_entity_map_failures(
    request: Request,
    _operator: Annotated[AuthenticatedOperator, _VIEWER_GEM_DEP],
    entity_type: str | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=500),
) -> GemSearchListResponse:
    """List FAILED / CONFLICT GEM app links for Customer Support 1-click Replay triage."""
    runtime = get_api_runtime(request)
    gem_repo = require_state_dependency(
        runtime.gem_repo, message="entity_map repository unavailable"
    )
    rows = await gem_repo.list_by_sync_status(
        sync_statuses=(GemSyncStatus.FAILED, GemSyncStatus.CONFLICT),
        entity_type=entity_type,
        limit=limit,
    )
    return GemSearchListResponse(
        items=[to_gem_entry_response(r) for r in rows],
        total_count=len(rows),
    )


@router.post("/api/v1/entity-map/merge", response_model=MergeEntityGroupsResponse)
async def merge_entity_groups(
    body: MergeEntityGroupsRequest,
    request: Request,
    operator: Annotated[AuthenticatedOperator, _OPERATOR_GEM_DEP],
) -> MergeEntityGroupsResponse:
    """Idempotently merge a duplicate dirty-data entity group into its canonical group."""
    runtime = get_api_runtime(request)
    gem_repo = require_state_dependency(
        runtime.gem_repo, message="entity_map repository unavailable"
    )
    clean_type = body.entity_type.strip().upper()
    if clean_type not in runtime.syncable_entities:
        raise_http_for_domain_error(
            ValidationError(
                code=EntitySyncErrorCode.UNSUPPORTED_ENTITY_TYPE.value,
                message=f"Entity type '{clean_type}' is not enabled on this cell.",
                remediation_hint="Provide an enabled canonical entity_type.",
            )
        )
    ops_store = require_ops_store(runtime)
    trace_id = generate_id(TRACE_ID_PREFIX)
    audit_res = await append_operator_audit(
        ops_store,
        operator=operator,
        action=EntitySyncAuditAction.ENTITY_MAP_GROUP_MERGE.value,
        resource_type=_GEM_RESOURCE,
        resource_id=body.canonical_group_id,
        reason=body.reason,
        now=utc_now(),
        metadata={
            "entity_type": clean_type,
            "duplicate_group_id": body.duplicate_group_id,
            "trace_id": trace_id,
        },
    )
    if audit_res.is_err:
        raise_http_for_domain_error(audit_res.unwrap_err())
    service = EntityMatchMergeService(gem_repo=gem_repo, registry=runtime.syncable_entities)
    res = await service.merge_groups(
        entity_type=clean_type,
        canonical_group_id=body.canonical_group_id,
        duplicate_group_id=body.duplicate_group_id,
        trace_id=trace_id,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    receipt = res.unwrap()
    return MergeEntityGroupsResponse(
        entity_type=receipt.entity_type,
        canonical_group_id=receipt.canonical_group_id,
        duplicate_group_id=receipt.duplicate_group_id,
        gem_rows_moved=receipt.gem_rows_moved,
        entity_rows_moved=receipt.entity_rows_moved,
    )


__all__ = ["router"]
