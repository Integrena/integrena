"""Layer-1 FastAPI router for declarative Entity Sync Route CRUD & Initial Push dispatch."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request

from api.routers.entity_sync._schemas import (
    CreateEntitySyncRouteRequest,
    DeleteEntitySyncRouteResponse,
    EntitySyncRouteListResponse,
    EntitySyncRouteResponse,
    PatchEntitySyncRouteRequest,
    TriggerInitialPushRequest,
    TriggerInitialPushResponse,
    to_sync_route_response,
)
from api.runtime import get_api_runtime, require_ops_store
from audit import append_operator_audit
from authz import PlatformCapability
from entity_map import (
    ConflictPolicy,
    EntitySyncDispatchMode,
    EntitySyncRoute,
    GemOperation,
    SyncDirection,
)
from entity_sync import (
    WORKFLOW_ENTITY_INITIAL_PUSH,
    EntitySyncAuditAction,
    EntitySyncErrorCode,
    build_entity_initial_push_workflow_id,
)
from http_api import (
    AuthenticatedOperator,
    RequireCapability,
    raise_http_for_domain_error,
    require_state_dependency,
    utc_now,
)
from seedwork import TRACE_ID_PREFIX, NotFoundError, ValidationError, generate_id

router = APIRouter(tags=["entity-sync"])

_ROUTE_RESOURCE = "entity_sync_route"

_VIEWER_ROUTE_DEP = Depends(
    RequireCapability(PlatformCapability.OPS_VIEWER, resource_type=_ROUTE_RESOURCE)
)
_ADMIN_ROUTE_DEP = Depends(
    RequireCapability(PlatformCapability.OPS_REPLAY_ADMIN, resource_type=_ROUTE_RESOURCE)
)
_ADMIN_ROUTE_ITEM_DEP = Depends(
    RequireCapability(
        PlatformCapability.OPS_REPLAY_ADMIN,
        resource_type=_ROUTE_RESOURCE,
        resource_id_param="route_id",
    )
)


@router.get("/api/v1/entity-sync-routes", response_model=EntitySyncRouteListResponse)
async def list_entity_sync_routes(
    request: Request,
    _operator: Annotated[AuthenticatedOperator, _VIEWER_ROUTE_DEP],
    entity_type: str | None = Query(default=None),
    enabled_only: bool = Query(default=False),
    limit: int = Query(default=100, ge=1, le=500),
) -> EntitySyncRouteListResponse:
    """List declarative cross-app EntitySyncRoute rules."""
    runtime = get_api_runtime(request)
    route_repo = require_state_dependency(
        runtime.sync_route_repo, message="entity sync route repository unavailable"
    )
    routes = await route_repo.list_routes(
        entity_type=entity_type, enabled_only=enabled_only, limit=limit
    )
    return EntitySyncRouteListResponse(
        items=[to_sync_route_response(r) for r in routes],
        total_count=len(routes),
    )


@router.post("/api/v1/entity-sync-routes", response_model=EntitySyncRouteResponse, status_code=201)
async def create_entity_sync_route(
    body: CreateEntitySyncRouteRequest,
    request: Request,
    operator: Annotated[AuthenticatedOperator, _ADMIN_ROUTE_DEP],
) -> EntitySyncRouteResponse:
    """Create a declarative 1-way or 2-way cross-app EntitySyncRoute."""
    runtime = get_api_runtime(request)
    route_repo = require_state_dependency(
        runtime.sync_route_repo, message="entity sync route repository unavailable"
    )
    clean_entity_type = body.entity_type.strip().upper()
    if clean_entity_type not in runtime.syncable_entities:
        raise_http_for_domain_error(
            ValidationError(
                code=EntitySyncErrorCode.UNSUPPORTED_ENTITY_TYPE.value,
                message=f"Entity type '{clean_entity_type}' is not enabled on this cell.",
                remediation_hint="Enable the module owning this entity before creating a sync route.",
            )
        )
    try:
        direction = SyncDirection(body.sync_direction.strip().upper())
        policy = ConflictPolicy(body.conflict_policy.strip().upper())
        dispatch = EntitySyncDispatchMode(body.dispatch_mode.strip().upper())
        ops = tuple(GemOperation(op.strip().upper()) for op in body.allowed_operations)
    except ValueError as exc:
        raise_http_for_domain_error(
            ValidationError(
                code=EntitySyncErrorCode.INVALID_SYNC_ROUTE_ENUM.value,
                message=f"Invalid sync route option: {exc}",
                remediation_hint="Use valid SyncDirection, ConflictPolicy, and GemOperation enums.",
            )
        )
    route_res = EntitySyncRoute.create(
        name=body.name,
        entity_type=body.entity_type,
        source_connection_id=body.source_connection_id,
        target_connection_id=body.target_connection_id,
        sync_direction=direction,
        allowed_operations=ops,
        synced_fields=body.synced_fields,
        conflict_policy=policy,
        field_owners=body.field_owners,
        dispatch_mode=dispatch,
        is_enabled=body.is_enabled,
        now_utc=utc_now(),
    )
    if route_res.is_err:
        raise_http_for_domain_error(route_res.unwrap_err())
    route = route_res.unwrap()
    ops_store = require_ops_store(runtime)
    audit_res = await append_operator_audit(
        ops_store,
        operator=operator,
        action=EntitySyncAuditAction.ENTITY_SYNC_ROUTE_UPSERT.value,
        resource_type=_ROUTE_RESOURCE,
        resource_id=route.id,
        reason=body.reason,
        now=utc_now(),
    )
    if audit_res.is_err:
        raise_http_for_domain_error(audit_res.unwrap_err())
    saved_res = await route_repo.upsert_route(route)
    if saved_res.is_err:
        raise_http_for_domain_error(saved_res.unwrap_err())
    return to_sync_route_response(saved_res.unwrap())


@router.patch("/api/v1/entity-sync-routes/{route_id}", response_model=EntitySyncRouteResponse)
async def patch_entity_sync_route(
    route_id: str,
    body: PatchEntitySyncRouteRequest,
    request: Request,
    operator: Annotated[AuthenticatedOperator, _ADMIN_ROUTE_ITEM_DEP],
) -> EntitySyncRouteResponse:
    """Enable or pause an EntitySyncRoute with audited governance."""
    runtime = get_api_runtime(request)
    route_repo = require_state_dependency(
        runtime.sync_route_repo, message="entity sync route repository unavailable"
    )
    existing = await route_repo.get_by_id(route_id)
    if existing is None:
        raise_http_for_domain_error(
            NotFoundError(
                code=EntitySyncErrorCode.ENTITY_SYNC_ROUTE_NOT_FOUND.value,
                message=f"EntitySyncRoute '{route_id}' was not found.",
                remediation_hint="Verify route_id via GET /api/v1/entity-sync-routes.",
            )
        )
    now = utc_now()
    ops_store = require_ops_store(runtime)
    audit_res = await append_operator_audit(
        ops_store,
        operator=operator,
        action=EntitySyncAuditAction.ENTITY_SYNC_ROUTE_TOGGLE.value,
        resource_type=_ROUTE_RESOURCE,
        resource_id=route_id,
        reason=body.reason,
        now=now,
        metadata={"is_enabled": str(body.is_enabled).lower()},
    )
    if audit_res.is_err:
        raise_http_for_domain_error(audit_res.unwrap_err())
    updated_res = existing.with_enabled(is_enabled=body.is_enabled, updated_at_utc=now)
    if updated_res.is_err:
        raise_http_for_domain_error(updated_res.unwrap_err())
    saved_res = await route_repo.upsert_route(updated_res.unwrap())
    if saved_res.is_err:
        raise_http_for_domain_error(saved_res.unwrap_err())
    return to_sync_route_response(saved_res.unwrap())


@router.delete(
    "/api/v1/entity-sync-routes/{route_id}", response_model=DeleteEntitySyncRouteResponse
)
async def delete_entity_sync_route(
    route_id: str,
    request: Request,
    operator: Annotated[AuthenticatedOperator, _ADMIN_ROUTE_ITEM_DEP],
    reason: str = Query(default="Deleted entity sync route", min_length=5, max_length=500),
) -> DeleteEntitySyncRouteResponse:
    """Delete an EntitySyncRoute with fail-closed operator audit logging."""
    runtime = get_api_runtime(request)
    route_repo = require_state_dependency(
        runtime.sync_route_repo, message="entity sync route repository unavailable"
    )
    existing = await route_repo.get_by_id(route_id)
    if existing is None:
        raise_http_for_domain_error(
            NotFoundError(
                code=EntitySyncErrorCode.ENTITY_SYNC_ROUTE_NOT_FOUND.value,
                message=f"EntitySyncRoute '{route_id}' was not found.",
                remediation_hint="Verify route_id via GET /api/v1/entity-sync-routes.",
            )
        )
    ops_store = require_ops_store(runtime)
    audit_res = await append_operator_audit(
        ops_store,
        operator=operator,
        action=EntitySyncAuditAction.ENTITY_SYNC_ROUTE_DELETE.value,
        resource_type=_ROUTE_RESOURCE,
        resource_id=route_id,
        reason=reason,
        now=utc_now(),
    )
    if audit_res.is_err:
        raise_http_for_domain_error(audit_res.unwrap_err())
    del_res = await route_repo.delete_route(route_id)
    if del_res.is_err:
        raise_http_for_domain_error(del_res.unwrap_err())
    if not del_res.unwrap():
        raise_http_for_domain_error(
            NotFoundError(
                code=EntitySyncErrorCode.ENTITY_SYNC_ROUTE_NOT_FOUND.value,
                message=f"EntitySyncRoute '{route_id}' was not found.",
                remediation_hint="Verify route_id via GET /api/v1/entity-sync-routes.",
            )
        )
    return DeleteEntitySyncRouteResponse(route_id=route_id, deleted=True)


@router.post(
    "/api/v1/entity-sync-routes/{route_id}/initial-push",
    response_model=TriggerInitialPushResponse,
    status_code=202,
)
async def trigger_entity_sync_initial_push(
    route_id: str,
    body: TriggerInitialPushRequest,
    request: Request,
    operator: Annotated[AuthenticatedOperator, _ADMIN_ROUTE_ITEM_DEP],
) -> TriggerInitialPushResponse:
    """Start a durable Temporal cursor-loop Initial Full Push seeding any entity to a new app."""
    runtime = get_api_runtime(request)
    route_repo = require_state_dependency(
        runtime.sync_route_repo, message="entity sync route repository unavailable"
    )
    dispatcher = require_state_dependency(
        runtime.ingress_dispatcher, message="temporal ingress dispatcher unavailable"
    )
    route = await route_repo.get_by_id(route_id)
    if route is None:
        raise_http_for_domain_error(
            NotFoundError(
                code=EntitySyncErrorCode.ENTITY_SYNC_ROUTE_NOT_FOUND.value,
                message=f"EntitySyncRoute '{route_id}' was not found.",
                remediation_hint="Verify route_id via GET /api/v1/entity-sync-routes.",
            )
        )
    if route.entity_type not in runtime.syncable_entities:
        raise_http_for_domain_error(
            ValidationError(
                code=EntitySyncErrorCode.UNSUPPORTED_ENTITY_TYPE.value,
                message=f"Entity type '{route.entity_type}' is not enabled on this cell.",
                remediation_hint="Enable the module owning this entity before starting an initial push.",
            )
        )
    origin_trace_id = generate_id(TRACE_ID_PREFIX)
    workflow_id = build_entity_initial_push_workflow_id(
        entity_type=route.entity_type,
        route_id=route.id,
        origin_trace_id=origin_trace_id,
    )
    ops_store = require_ops_store(runtime)
    audit_res = await append_operator_audit(
        ops_store,
        operator=operator,
        action=EntitySyncAuditAction.ENTITY_SYNC_INITIAL_PUSH.value,
        resource_type=_ROUTE_RESOURCE,
        resource_id=route.id,
        reason=body.reason,
        now=utc_now(),
        metadata={
            "entity_type": route.entity_type,
            "workflow_id": workflow_id,
            "origin_trace_id": origin_trace_id,
        },
    )
    if audit_res.is_err:
        raise_http_for_domain_error(audit_res.unwrap_err())
    start_res = await dispatcher.start_command_workflow(
        workflow_type=WORKFLOW_ENTITY_INITIAL_PUSH,
        workflow_id=workflow_id,
        payload={
            "entity_type": route.entity_type,
            "route_id": route.id,
            "target_connection_id": route.target_connection_id,
            "target_app_slug": body.target_app_slug.strip().lower(),
            "target_external_entity": body.target_external_entity.strip(),
            "origin_trace_id": origin_trace_id,
            "batch_size": body.batch_size,
        },
    )
    if start_res.is_err:
        raise_http_for_domain_error(start_res.unwrap_err())
    return TriggerInitialPushResponse(
        entity_type=route.entity_type,
        route_id=route.id,
        workflow_id=start_res.unwrap(),
        origin_trace_id=origin_trace_id,
    )


__all__ = ["router"]
