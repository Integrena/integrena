"""SRP API tests for /api/v1/workflows/catalog projection and bounded schedule filtering."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime

import pytest

from api.application.workflows import ListWorkflowCatalogUseCase
from api.application.workflows.queries import collect_schedules_bounded
from connections import (
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionSpec,
    SyncMode,
    schedule_id_for,
    sync_workflow_id_prefix_for,
)
from seedwork import DomainError, Result
from temporal import (
    WorkflowExecutionPage,
    WorkflowExecutionStatus,
    WorkflowExecutionSummary,
    WorkflowSchedulePage,
    WorkflowScheduleSummary,
)

from ._workflow_test_fakes import StubWorkflowOps
from .test_workflows_api_reads import _build_rich_workflow_client


@pytest.mark.unit
def test_workflow_catalog_projects_solution_workflows() -> None:
    client = _build_rich_workflow_client()
    catalog = client.get("/api/v1/workflows/catalog", headers={"Authorization": "Bearer tok"})
    assert catalog.status_code == 200
    static_by_type = {
        item["workflow_type"]: item
        for item in catalog.json()["items"]
        if item["connection_entity_id"] is None
    }

    outage = static_by_type["energy.OutageBatchWorkflow"]
    assert outage["display_name"] == "Real-Time Outage Detection (HES → OMS)"
    assert outage["latest_run_status"] == "COMPLETED"
    assert outage["entity_keys"] == ["meter_events"]
    assert outage["entity_filters"] == {"meter_events": {"event_category": "OUTAGE"}}
    assert outage["bulk_view"] is None
    assert outage["is_system"] is False
    assert outage["active_schedule_count"] == 0
    assert outage["next_scheduled_run_utc"] is None

    billing_meter = static_by_type["energy.BillingMeterProfileReadWorkflow"]
    assert billing_meter["is_system"] is False
    assert billing_meter["entity_keys"] == ["profile_read_batches", "profile_read_commands"]
    assert billing_meter["entity_filters"] == {
        "profile_read_batches": {"profile_name": "BILLING_PROFILE", "command_to": "Meter"},
        "profile_read_commands": {"profile_name": "BILLING_PROFILE", "command_to": "Meter"},
    }

    sweep = static_by_type["energy.OutageEscalationSweepWorkflow"]
    assert sweep["active_schedule_count"] == 1
    assert sweep["next_scheduled_run_utc"] == "2026-12-15T10:00:00Z"

    extract = static_by_type["energy.MdmHesExtractWorkflow"]
    assert extract["bulk_view"] == "BULK_EXTRACTIONS"
    assert extract["entity_keys"] == ["interval_readings"]


@pytest.mark.unit
def test_workflow_catalog_projects_system_workflows() -> None:
    client = _build_rich_workflow_client()
    catalog = client.get("/api/v1/workflows/catalog", headers={"Authorization": "Bearer tok"})
    assert catalog.status_code == 200
    static_by_type = {
        item["workflow_type"]: item
        for item in catalog.json()["items"]
        if item["connection_entity_id"] is None
    }

    sync = static_by_type["energy.ConnectionEntitySyncWorkflow"]
    assert sync["entity_keys"] == [
        "consumers",
        "premises",
        "service_points",
        "meter_assets",
        "grid_topology",
    ]
    assert sync["bulk_view"] == "INGEST_BATCHES"
    assert sync["is_system"] is True
    assert sync["active_schedule_count"] == 1
    assert sync["next_scheduled_run_utc"] == "2026-12-15T10:00:00Z"

    assert static_by_type["energy.ReplayWorkflow"]["is_system"] is True
    assert "energy.HesVendorExtractChildWorkflow" not in static_by_type


@pytest.mark.unit
def test_workflow_catalog_projects_connection_syncs() -> None:
    client = _build_rich_workflow_client()
    catalog = client.get("/api/v1/workflows/catalog", headers={"Authorization": "Bearer tok"})
    assert catalog.status_code == 200
    conn_sync_items = [
        item for item in catalog.json()["items"] if item["connection_entity_id"] is not None
    ]
    assert len(conn_sync_items) == 1
    sap_consumer = conn_sync_items[0]
    assert sap_consumer["display_name"] == "SAP IS-U → Consumer"
    assert sap_consumer["tags"] == ["sync"]
    assert sap_consumer["is_system"] is False
    assert sap_consumer["entity_keys"] == ["consumers"]
    assert sap_consumer["workflow_id_prefix"].startswith("sync:")
    assert not sap_consumer["workflow_id_prefix"].endswith(":")
    assert sap_consumer["schedule_id"].startswith("sync-sched-")
    assert sap_consumer["active_schedule_count"] == 1
    assert sap_consumer["latest_run_status"] == "COMPLETED"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_workflow_catalog_matches_hyphenated_scheduled_sync_runs() -> None:
    now = datetime(2026, 12, 15, 10, 0, tzinfo=UTC)
    conn = ConnectionSpec.create(
        name="SAP IS-U",
        slug="sap-isu-mt",
        category="ERP",
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://localhost:9100/sap",
        auth_type=ConnectionAuthType.NONE,
        now_utc=now,
    ).unwrap()
    ent = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="Consumer",
        canonical_entity_type="consumer",
        sync_mode=SyncMode.SCHEDULED,
        schedule_interval="15m",
        now_utc=now,
    ).unwrap()
    scheduled_wf_id = f"{sync_workflow_id_prefix_for(conn.id, ent.id)}-2026-12-15T10:00:00Z"
    tenant_sched_id = f"tenant-a:{schedule_id_for(conn.id, ent.id)}"

    class _TenantSyncOps(StubWorkflowOps):
        async def list_workflows(
            self,
            *,
            status: WorkflowExecutionStatus | None = None,
            workflow_type: str | None = None,
            workflow_types: Sequence[str] | None = None,
            task_queue: str | None = None,
            workflow_id_prefix: str | None = None,
            page_size: int = 25,
            next_page_token: str | None = None,
        ) -> Result[WorkflowExecutionPage, DomainError]:
            _ = (status, workflow_type, workflow_types, task_queue, page_size, next_page_token)
            items = (
                WorkflowExecutionSummary(
                    workflow_id=scheduled_wf_id,
                    run_id="run-sched-1",
                    workflow_type="energy.ConnectionEntitySyncWorkflow",
                    status=WorkflowExecutionStatus.COMPLETED,
                    task_queue="default",
                    start_time_utc=now,
                    close_time_utc=now,
                    execution_duration_ms=150,
                    history_length=9,
                ),
            )
            matched = tuple(
                i
                for i in items
                if workflow_id_prefix is None or i.workflow_id.startswith(workflow_id_prefix)
            )
            return Result.ok(WorkflowExecutionPage(items=matched, next_page_token=None))

        async def list_schedules(
            self, *, page_size: int = 25, next_page_token: str | None = None
        ) -> Result[WorkflowSchedulePage, DomainError]:
            _ = (page_size, next_page_token)
            return Result.ok(
                WorkflowSchedulePage(
                    items=(
                        WorkflowScheduleSummary(
                            schedule_id=tenant_sched_id,
                            workflow_type="energy.ConnectionEntitySyncWorkflow",
                            paused=False,
                            notes=None,
                            cadence_label="Every 15m",
                            next_action_utc=now,
                            recent_action_count=2,
                        ),
                    ),
                    next_page_token=None,
                )
            )

    ops = _TenantSyncOps()
    use_case = ListWorkflowCatalogUseCase(
        workflow_ops=ops,
        default_connection_sync_workflow_name="energy.ConnectionEntitySyncWorkflow",
        connections=(conn,),
        entities=(ent,),
    )
    items = (await use_case.execute()).unwrap()
    assert len(items) == 1
    assert items[0].latest_run_id == scheduled_wf_id
    assert items[0].active_schedule_count == 1
    assert items[0].next_scheduled_run_utc == now

    matched_scheds = (
        await collect_schedules_bounded(ops, schedule_id=schedule_id_for(conn.id, ent.id))
    ).unwrap()
    assert [s.schedule_id for s in matched_scheds] == [tenant_sched_id]


@pytest.mark.unit
def test_workflow_schedules_filters_by_workflow_type() -> None:
    client = _build_rich_workflow_client()
    filtered = client.get(
        "/api/v1/workflows/schedules?workflow_type=energy.OutageEscalationSweepWorkflow",
        headers={"Authorization": "Bearer tok"},
    )
    assert filtered.status_code == 200
    items = filtered.json()["items"]
    assert [item["schedule_id"] for item in items] == ["sched-outage-sweep-5m"]
    assert items[0]["workflow_type"] == "energy.OutageEscalationSweepWorkflow"


@pytest.mark.unit
def test_workflow_schedules_filters_by_schedule_id() -> None:
    client = _build_rich_workflow_client()
    by_id = client.get(
        "/api/v1/workflows/schedules?schedule_id=sched-outage-sweep-5m",
        headers={"Authorization": "Bearer tok"},
    )
    assert by_id.status_code == 200
    assert [item["schedule_id"] for item in by_id.json()["items"]] == ["sched-outage-sweep-5m"]
