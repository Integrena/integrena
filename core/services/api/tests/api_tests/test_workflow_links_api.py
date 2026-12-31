"""Layer-2 API tests for /workflows/{id}/links, catalog tree fields, and lineage link search."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import ApiRuntime
from authz import PlatformCapability
from correlation import (
    WorkflowLink,
    WorkflowLinkErrorCode,
    WorkflowLinkKind,
    WorkflowLinkRepositoryPort,
    WorkflowLinkStatus,
)
from http_api import ApiModuleExtensions
from http_api.routers import lineage as lineage_router_module
from runtime.catalog import empty_api_module_catalog
from temporal import WorkflowCatalogEntryDto, WorkflowTriggerKind

from ._workflow_links_fakes import BearerAuthzRuntime, StubLineageProvider, StubWorkflowLinkRepo
from ._workflow_test_fakes import StubWorkflowOps

_NOW = datetime(2026, 12, 20, 12, 0, 0, tzinfo=UTC)


def _build_client(
    *,
    link_repo: WorkflowLinkRepositoryPort | None,
    allowed_caps: set[PlatformCapability] | None = None,
) -> TestClient:
    entries = (
        WorkflowCatalogEntryDto(
            workflow_type="orders.DispatchWorkflow",
            display_name="Send Order to Partner",
            tags=("orders",),
            trigger_kind=WorkflowTriggerKind.API,
            task_queue="default",
            description="Dispatches order request and waits for partner callback.",
            flow_group_key="orders-live-sync",
            flow_group_label="Live Partner Orders",
            step_order=1,
        ),
        WorkflowCatalogEntryDto(
            workflow_type="orders.CallbackWorkflow",
            display_name="Receive Order Callback",
            tags=("orders",),
            trigger_kind=WorkflowTriggerKind.WEBHOOK,
            task_queue="default",
            description="Processes async partner callback and completes parent link.",
            flow_group_key="orders-live-sync",
            flow_group_label="Live Partner Orders",
            parent_workflow_type="orders.DispatchWorkflow",
            step_order=2,
        ),
    )
    catalog = replace(
        empty_api_module_catalog(),
        workflow_catalog=entries,
        workflow_catalog_by_type={e.workflow_type: e for e in entries},
    )
    runtime = ApiRuntime(
        authz_runtime=BearerAuthzRuntime(
            allowed_caps={PlatformCapability.OPS_VIEWER} if allowed_caps is None else allowed_caps
        ),
        workflow_ops=StubWorkflowOps(),
        workflow_link_repo=link_repo,
        module_catalog=catalog,
        module_extensions=ApiModuleExtensions(lineage_search_provider=StubLineageProvider()),
    )
    app = create_app(runtime=runtime)
    app.include_router(lineage_router_module.router)
    return TestClient(app)


@pytest.mark.unit
def test_get_workflow_links_returns_paginated_tree_status_filter() -> None:
    waiting_link = WorkflowLink.create(
        module_name="orders",
        parent_workflow_id="orders:batch-1",
        parent_workflow_type="orders.DispatchWorkflow",
        child_workflow_type="orders.CallbackWorkflow",
        link_kind=WorkflowLinkKind.ASYNC_CALLBACK,
        status=WorkflowLinkStatus.WAITING,
        correlation_key="partner:job-101",
        item_label="Order #101",
        waiting_on_label="Partner Webhook",
        root_trace_id="ig_trc_101",
        expires_at_utc=_NOW + timedelta(minutes=15),
        clock=lambda: _NOW,
    )
    completed_link = WorkflowLink.create(
        module_name="orders",
        parent_workflow_id="orders:batch-1",
        parent_workflow_type="orders.DispatchWorkflow",
        child_workflow_id="orders:cb-102",
        child_workflow_type="orders.CallbackWorkflow",
        link_kind=WorkflowLinkKind.ASYNC_CALLBACK,
        status=WorkflowLinkStatus.COMPLETED,
        correlation_key="partner:job-102",
        item_label="Order #102",
        root_trace_id="ig_trc_101",
        child_trace_id="ig_trc_102",
        clock=lambda: _NOW,
    )
    client = _build_client(link_repo=StubWorkflowLinkRepo((waiting_link, completed_link)))

    resp = client.get(
        "/api/v1/workflows/orders:batch-1/links?limit=1",
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["workflow_id"] == "orders:batch-1"
    assert body["parent_link"] is None
    assert body["counts"] == {
        "waiting": 1,
        "running": 0,
        "completed": 1,
        "failed": 0,
        "expired": 0,
        "late_suppressed": 0,
        "total": 2,
    }
    assert len(body["items"]) == 1
    assert body["items"][0]["parent_display_name"] == "Send Order to Partner"
    assert body["items"][0]["parent_trigger_label"] == "API"
    assert body["items"][0]["child_display_name"] == "Receive Order Callback"
    assert body["items"][0]["child_trigger_label"] == "Webhook"
    assert body["next_cursor"] == "next-page-token"

    filtered = client.get(
        "/api/v1/workflows/orders:batch-1/links?status=WAITING",
        headers={"Authorization": "Bearer tok"},
    )
    assert filtered.status_code == 200
    assert [x["item_label"] for x in filtered.json()["items"]] == ["Order #101"]

    child_resp = client.get(
        "/api/v1/workflows/orders:cb-102/links",
        headers={"Authorization": "Bearer tok"},
    )
    assert child_resp.status_code == 200
    assert child_resp.json()["parent_link"]["parent_workflow_id"] == "orders:batch-1"
    assert child_resp.json()["parent_link"]["parent_display_name"] == "Send Order to Partner"
    assert child_resp.json()["parent_link"]["parent_trigger_label"] == "API"


@pytest.mark.unit
def test_workflow_links_enforces_authz_unwired_fail_closed() -> None:
    unauth_client = _build_client(link_repo=StubWorkflowLinkRepo())
    assert unauth_client.get("/api/v1/workflows/orders:batch-1/links").status_code == 401

    no_role_client = _build_client(link_repo=StubWorkflowLinkRepo(), allowed_caps=set())
    assert (
        no_role_client.get(
            "/api/v1/workflows/orders:batch-1/links",
            headers={"Authorization": "Bearer tok"},
        ).status_code
        == 403
    )

    unwired_client = _build_client(link_repo=None)
    res = unwired_client.get(
        "/api/v1/workflows/orders:batch-1/links",
        headers={"Authorization": "Bearer tok"},
    )
    assert res.status_code == 503
    assert res.json()["detail"]["code"] == WorkflowLinkErrorCode.UNAVAILABLE.value


@pytest.mark.unit
def test_catalog_tree_metadata_lineage_workflow_links_enrichment() -> None:
    waiting_link = WorkflowLink.create(
        module_name="orders",
        parent_workflow_id="orders:batch-9",
        parent_workflow_type="orders.DispatchWorkflow",
        child_workflow_type="orders.CallbackWorkflow",
        link_kind=WorkflowLinkKind.ASYNC_CALLBACK,
        status=WorkflowLinkStatus.WAITING,
        correlation_key="partner:job-900",
        item_label="Order #900",
        root_trace_id="ig_trc_900",
        clock=lambda: _NOW,
    )
    client = _build_client(link_repo=StubWorkflowLinkRepo((waiting_link,)))

    cat = client.get("/api/v1/workflows/catalog", headers={"Authorization": "Bearer tok"})
    assert cat.status_code == 200
    by_type = {item["workflow_type"]: item for item in cat.json()["items"]}
    dispatch = by_type["orders.DispatchWorkflow"]
    callback = by_type["orders.CallbackWorkflow"]
    assert dispatch["flow_group_key"] == "orders-live-sync"
    assert dispatch["flow_group_label"] == "Live Partner Orders"
    assert dispatch["step_order"] == 1
    assert dispatch["waiting_links_count"] == 1
    assert callback["parent_workflow_type"] == "orders.DispatchWorkflow"
    assert callback["step_order"] == 2
    assert callback["waiting_links_count"] == 0

    lineage = client.get(
        "/api/v1/lineage/search?q=partner:job-900",
        headers={"Authorization": "Bearer tok"},
    )
    assert lineage.status_code == 200
    assert len(lineage.json()["workflow_links"]) == 1
    assert lineage.json()["workflow_links"][0]["parent_workflow_id"] == "orders:batch-9"
