"""Pure HTTP FastAPI router for Global Entity Map (GEM) Explorer & Match/Merge."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request

from authz import PlatformCapability
from energy.data.read_models.api_state import ENERGY_STATE_KEY, EnergyApiState
from energy.domain.models import EnergyAuditAction, EnergyEntity
from energy.use_cases.entity_sync._route_schemas import (
    EntityGroupDetailResponse,
    GemSearchListResponse,
    MergeEntityGroupsRequest,
    MergeEntityGroupsResponse,
    compute_entity_field_diffs,
    to_entity_app_row_response,
    to_gem_entry_response,
)
from energy.use_cases.entity_sync.contracts import EntitySyncErrorCode
from energy.use_cases.entity_sync.match_merge_service import EntityMatchMergeService
from entity_map import GemSyncStatus
from http_api import (
    AuthenticatedOperator,
    PiiVisibilityMode,
    RequireCapability,
    append_operator_audit,
    mask_email,
    mask_name,
    mask_phone,
    raise_http_for_domain_error,
    require_host_platform_ops_store,
    require_module_state,
    require_state_dependency,
    resolve_resource_pii_visibility_mode,
    utc_now,
)
from seedwork import NotFoundError

router = APIRouter(tags=["entity-sync"])

_GEM_RESOURCE = "entity_map"
_DEFAULT_ENTITY_TYPE = EnergyEntity.CONSUMER.value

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
    entity_type: str = Query(default=_DEFAULT_ENTITY_TYPE),
) -> EntityGroupDetailResponse:
    """Inspect all connected app rows, GEM crosswalk status, and field diffs for one group."""
    state = require_module_state(request, ENERGY_STATE_KEY, EnergyApiState)
    gem_repo = require_state_dependency(state.gem_repo, message="entity_map repository unavailable")
    consumer_repo = require_state_dependency(
        state.consumer_repo, message="consumer repository unavailable"
    )

    # Audit-first fail-closed PII guard BEFORE any PII-bearing DB reads
    pii_mode = await resolve_resource_pii_visibility_mode(
        request=request,
        operator=operator,
        resource_type=_GEM_RESOURCE,
        resource_id=group_id,
    )
    if pii_mode is PiiVisibilityMode.UNMASKED:
        ops_store = require_host_platform_ops_store(request)
        audit_res = await append_operator_audit(
            ops_store,
            operator=operator,
            action=EnergyAuditAction.ENTITY_MAP_PII_READ.value,
            resource_type=_GEM_RESOURCE,
            resource_id=group_id,
            reason="Customer support cross-app entity inspection",
            now=utc_now(),
        )
        if audit_res.is_err:
            raise_http_for_domain_error(audit_res.unwrap_err())

    entries = list(await gem_repo.list_by_group(entity_type=entity_type, group_id=group_id))
    if not entries:
        raise_http_for_domain_error(
            NotFoundError(
                code=EntitySyncErrorCode.ENTITY_GROUP_NOT_FOUND.value,
                message=f"Entity group '{group_id}' was not found.",
                remediation_hint="Search by CA Number or external ID to locate a valid group_id.",
            )
        )

    consumers = (
        list(await consumer_repo.list_by_group(group_id))
        if entries[0].entity_type == EnergyEntity.CONSUMER.value
        else []
    )
    masked = pii_mode is not PiiVisibilityMode.UNMASKED
    app_rows = [
        to_entity_app_row_response(
            c,
            masked=masked,
            mask_name_fn=mask_name,
            mask_email_fn=mask_email,
            mask_phone_fn=mask_phone,
        )
        for c in consumers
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
    """Search GEM crosswalk rows by CA Number, external ID, or group ID."""
    state = require_module_state(request, ENERGY_STATE_KEY, EnergyApiState)
    gem_repo = require_state_dependency(state.gem_repo, message="entity_map repository unavailable")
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
    state = require_module_state(request, ENERGY_STATE_KEY, EnergyApiState)
    gem_repo = require_state_dependency(state.gem_repo, message="entity_map repository unavailable")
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
    """Atomically merge a duplicate dirty-data entity group into its canonical group."""
    state = require_module_state(request, ENERGY_STATE_KEY, EnergyApiState)
    gem_repo = require_state_dependency(state.gem_repo, message="entity_map repository unavailable")
    consumer_repo = require_state_dependency(
        state.consumer_repo, message="consumer repository unavailable"
    )
    ops_store = require_host_platform_ops_store(request)
    audit_res = await append_operator_audit(
        ops_store,
        operator=operator,
        action=EnergyAuditAction.ENTITY_MAP_GROUP_MERGE.value,
        resource_type=_GEM_RESOURCE,
        resource_id=body.canonical_group_id,
        reason=body.reason,
        now=utc_now(),
        metadata={"duplicate_group_id": body.duplicate_group_id},
    )
    if audit_res.is_err:
        raise_http_for_domain_error(audit_res.unwrap_err())
    service = EntityMatchMergeService(gem_repo=gem_repo, consumer_repo=consumer_repo)
    res = await service.merge_groups(
        canonical_group_id=body.canonical_group_id,
        duplicate_group_id=body.duplicate_group_id,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    receipt = res.unwrap()
    return MergeEntityGroupsResponse(
        canonical_group_id=receipt.canonical_group_id,
        duplicate_group_id=receipt.duplicate_group_id,
        gem_rows_moved=receipt.gem_rows_moved,
        consumer_rows_moved=receipt.consumer_rows_moved,
    )


__all__ = ["router"]
