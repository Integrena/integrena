"""FastAPI route for inspecting real-time inbound & quarantined webhook events on an entity."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request
from pydantic import BaseModel, Field

from api.application.connections import (
    ListEntityInboundEventsQuery,
    ListEntityInboundEventsUseCase,
)
from api.ports import AuthenticatedOperator, PiiVisibilityMode
from api.runtime import get_api_runtime
from audit import OperatorAuditEntry, PlatformAuditAction
from authz import PlatformCapability
from http_api import (
    RecordRawEventLineageResponse,
    RequireCapability,
    raise_http_for_domain_error,
    resolve_resource_pii_visibility_mode,
    serialize_raw_event_lineage,
)

router = APIRouter(prefix="/api/v1/connections", tags=["connections"])


class EntityInboundEventsResponse(BaseModel):
    """Paginated inbound webhook audit events + quarantined count for one entity."""

    items: list[RecordRawEventLineageResponse] = Field(default_factory=list)
    total_count: int = 0
    quarantined_count: int = 0


@router.get(
    "/{connection_id}/entities/{entity_id}/events",
    response_model=EntityInboundEventsResponse,
)
async def list_entity_inbound_events(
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
    status: Annotated[str | None, Query(max_length=32)] = None,
    q: Annotated[str | None, Query(max_length=128)] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> EntityInboundEventsResponse:
    runtime = get_api_runtime(request)
    res = await ListEntityInboundEventsUseCase(
        connection_repo=runtime.connection_repo,
        webhook_endpoint_repo=runtime.webhook_endpoint_repo,
        raw_event_query=runtime.raw_event_query,
    ).execute(
        ListEntityInboundEventsQuery(
            connection_id=connection_id,
            entity_id=entity_id,
            status=status,
            trace_id_query=q,
            limit=limit,
            offset=offset,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    page = res.unwrap()

    visibility = PiiVisibilityMode.MASKED
    if page.items and runtime.platform_ops_store is not None:
        pii_mode = await resolve_resource_pii_visibility_mode(
            request,
            operator=operator,
            resource_type="connection_entity_events",
            resource_id=entity_id,
        )
        if pii_mode is PiiVisibilityMode.UNMASKED:
            audit_res = await runtime.platform_ops_store.append_audit_log(
                OperatorAuditEntry.create(
                    actor_subject=operator.subject,
                    action=PlatformAuditAction.PII_RECORD_VIEW.value,
                    resource_type="connection_entity_events",
                    resource_id=entity_id,
                    reason="Viewed unmasked inbound webhook event payloads on entity detail",
                    metadata=operator.audit_context_metadata(),
                )
            )
            if audit_res.is_err:
                raise_http_for_domain_error(audit_res.unwrap_err())
            visibility = PiiVisibilityMode.UNMASKED

    return EntityInboundEventsResponse(
        items=[serialize_raw_event_lineage(ev, visibility_mode=visibility) for ev in page.items],
        total_count=page.total_count,
        quarantined_count=page.quarantined_count,
    )
