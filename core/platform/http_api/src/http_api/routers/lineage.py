"""Generic Layer-1 global support search and 4-stage lineage HTTP endpoint."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, Request

from authz import PlatformCapability
from http_api.auth import RequireCapability
from http_api.errors import raise_http_for_domain_error
from http_api.host import get_api_host
from http_api.ports import AuthenticatedOperator
from http_api.schemas import serialize_workflow_link
from seedwork import JsonDict

router = APIRouter(prefix="/api/v1/lineage", tags=["lineage"])


@router.get("/search", response_model=JsonDict)
async def search_lineage(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="lineage")),
    ],
    q: Annotated[str, Query(min_length=1, max_length=256)],
) -> JsonDict:
    host = get_api_host(request)
    provider = host.module_extensions.lineage_search_provider
    if provider is None:
        raise HTTPException(
            status_code=503,
            detail={
                "code": "OPS_STORE_UNAVAILABLE",
                "message": "Lineage search provider is not configured on this API instance.",
                "remediation_hint": "Enable a module providing LineageSearchProviderPort.",
            },
        )
    res = await provider.search_lineage(query=q)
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
