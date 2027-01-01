"""Generic Layer-1 global support search and 4-stage lineage HTTP endpoint."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, Request

from audit import PlatformAuditAction
from authz import PlatformCapability
from http_api.audit_helpers import MAX_AUDIT_RESOURCE_ID_LENGTH, append_operator_audit
from http_api.auth import RequireCapability, resolve_resource_pii_visibility_mode
from http_api.errors import raise_http_for_domain_error
from http_api.host import get_api_host
from http_api.ports import AuthenticatedOperator
from http_api.schemas import serialize_workflow_link
from runtime.entity_specs import PiiVisibilityMode
from seedwork import JsonDict, utc_now

router = APIRouter(prefix="/api/v1/lineage", tags=["lineage"])


@router.get("/search", response_model=JsonDict)
async def search_lineage(
    request: Request,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="lineage")),
    ],
    q: Annotated[str, Query(min_length=1, max_length=256)],
) -> JsonDict:
    host = get_api_host(request)
    service = host.lineage_search_service
    if service is None:
        raise HTTPException(
            status_code=503,
            detail={
                "code": "OPS_STORE_UNAVAILABLE",
                "message": "Platform lineage search service is not initialized on this API instance.",
                "remediation_hint": "Verify PostgreSQL connectivity and API lifespan initialization.",
            },
        )
    visibility_mode = await resolve_resource_pii_visibility_mode(
        request,
        operator=operator,
        resource_type="lineage",
        resource_id=q,
    )
    if visibility_mode is PiiVisibilityMode.UNMASKED:
        audit_res = await append_operator_audit(
            host.platform_ops_store,
            operator=operator,
            action=PlatformAuditAction.PII_RECORD_VIEW,
            resource_type="lineage",
            resource_id=q[:MAX_AUDIT_RESOURCE_ID_LENGTH],
            reason="Operator executed unmasked global lineage search",
            now=utc_now(),
            metadata={"access_mode": "search"},
            failure_event="lineage_pii_audit_append_failed",
            unavailable_message="Audit log store is unavailable; refusing unmasked lineage search.",
        )
        if audit_res.is_err:
            raise_http_for_domain_error(audit_res.unwrap_err())
    res = await service.search_lineage(query=q, visibility_mode=visibility_mode)
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    payload = dict(res.unwrap())
    if host.workflow_link_repo is not None:
        links_res = await host.workflow_link_repo.search_by_correlation(query=q, limit=25)
        if links_res.is_err:
            raise_http_for_domain_error(links_res.unwrap_err())
        catalog_entries = host.resolved_module_catalog().workflow_catalog
        display_names = {entry.workflow_type: entry.display_name for entry in catalog_entries}
        trigger_labels = {
            entry.workflow_type: entry.trigger_kind.label for entry in catalog_entries
        }
        payload["workflow_links"] = [
            serialize_workflow_link(
                link, display_names=display_names, trigger_labels=trigger_labels
            ).model_dump(mode="json")
            for link in links_res.unwrap()
        ]
    return payload


__all__ = ["router"]
