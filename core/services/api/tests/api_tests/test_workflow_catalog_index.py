"""API & write-through tests for PostgreSQL CQRS ``temporal.index`` catalog reads (R-02)."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import cast

import pytest
from fastapi.testclient import TestClient

from api.adapters._temporal_ops_write_through import TemporalIndexWriteThrough
from api.main import create_app
from api.ports import ApiRuntime
from authz import PlatformCapability
from config import RuntimeSettings
from connections import (
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    SyncMode,
    schedule_id_for,
    sync_workflow_id_prefix_for,
)
from seedwork import TransientError
from temporal import (
    WorkflowExecutionStatus,
    WorkflowExecutionSummary,
    WorkflowScheduleSummary,
)

from ._connection_test_fakes import InMemoryConnectionRepo
from ._workflow_index_fakes import (
    InMemoryWorkflowIndex,
    OfflineTemporalOps,
    StubSingleConnectionRepo,
)
from ._workflow_test_fakes import StubAuthzRuntime, StubOpsStore


@pytest.mark.unit
def test_workflow_catalog_r02_serves_from_postgres_when_temporal_offline() -> None:
    now = datetime(2026, 12, 28, 15, 0, tzinfo=UTC)
    conn = ConnectionSpec.create(
        slug="sap-r02",
        name="SAP IS-U",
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
    prefix = sync_workflow_id_prefix_for(conn.id, ent.id)
    sched_id = schedule_id_for(conn.id, ent.id)

    index = InMemoryWorkflowIndex()
    index.executions["wf-outage-r02"] = WorkflowExecutionSummary(
        workflow_id="wf-outage-r02",
        run_id="run-outage-r02",
        workflow_type="energy.OutageEscalationSweepWorkflow",
        status=WorkflowExecutionStatus.COMPLETED,
        task_queue="critical",
        start_time_utc=now,
        close_time_utc=now,
        execution_duration_ms=40,
        history_length=6,
    )
    index.executions[f"{prefix}-20261228"] = WorkflowExecutionSummary(
        workflow_id=f"{prefix}-20261228",
        run_id="run-sync-r02",
        workflow_type="platform.ConnectionEntitySyncWorkflow",
        status=WorkflowExecutionStatus.RUNNING,
        task_queue="default",
        start_time_utc=now,
        close_time_utc=None,
        execution_duration_ms=None,
        history_length=3,
    )
    index.schedules[sched_id] = WorkflowScheduleSummary(
        schedule_id=sched_id,
        workflow_type="platform.ConnectionEntitySyncWorkflow",
        paused=False,
        notes=None,
        cadence_label="Every 15m",
        next_action_utc=now,
        recent_action_count=5,
    )

    offline_ops = OfflineTemporalOps()
    app = create_app(
        settings=RuntimeSettings.from_env(
            {"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_MODULES": "energy"}
        ),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_VIEWER}),
            platform_ops_store=StubOpsStore(),
            workflow_ops=offline_ops,
            workflow_index=index,
            connection_repo=cast(ConnectionRepositoryPort, StubSingleConnectionRepo(conn, ent)),
        ),
    )
    client = TestClient(app)
    resp = client.get("/api/v1/workflows/catalog", headers={"Authorization": "Bearer tok"})
    assert resp.status_code == 200
    assert offline_ops.rpc_count == 0

    items = resp.json()["items"]
    outage = next(i for i in items if i["workflow_type"] == "energy.OutageEscalationSweepWorkflow")
    assert outage["latest_run_id"] == "wf-outage-r02"
    assert outage["latest_run_status"] == "COMPLETED"

    consumer_sync = next(i for i in items if i["workflow_type"] == "energy.ConsumerSyncWorkflow")
    assert consumer_sync["latest_run_id"] == f"{prefix}-20261228"
    assert consumer_sync["latest_run_status"] == "RUNNING"
    assert consumer_sync["active_schedule_count"] == 1
    assert not any(i.get("connection_entity_id") == ent.id for i in items)


@pytest.mark.unit
def test_workflow_catalog_returns_503_when_index_unavailable() -> None:
    index = InMemoryWorkflowIndex()
    index.fail_reads = TransientError(code="WORKFLOW_INDEX_UNAVAILABLE", message="db offline")
    app = create_app(
        settings=RuntimeSettings.from_env(
            {"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_MODULES": "energy"}
        ),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_VIEWER}),
            platform_ops_store=StubOpsStore(),
            workflow_ops=OfflineTemporalOps(),
            workflow_index=index,
        ),
    )
    resp = TestClient(app).get("/api/v1/workflows/catalog", headers={"Authorization": "Bearer tok"})
    assert resp.status_code == 503
    assert resp.json()["detail"]["code"] == "WORKFLOW_INDEX_UNAVAILABLE"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_write_through_updates_index_tolerates_db_errors() -> None:
    now = datetime(2026, 12, 28, 16, 0, tzinfo=UTC)
    index = InMemoryWorkflowIndex()
    wt = TemporalIndexWriteThrough(writer=index, default_task_queue="default", clock=lambda: now)

    await wt.note_started("wf-wt-1", "platform.ConnectionEntitySyncWorkflow")
    assert index.executions["wf-wt-1"].status == WorkflowExecutionStatus.RUNNING

    await wt.note_terminal("wf-wt-1", WorkflowExecutionStatus.CANCELED)
    updated = index.executions["wf-wt-1"]
    assert updated.status == WorkflowExecutionStatus.CANCELED
    assert updated.workflow_type == "platform.ConnectionEntitySyncWorkflow"

    # Late optimistic start must NEVER regress an already terminal row back to RUNNING
    await wt.note_started("wf-wt-1", "platform.ConnectionEntitySyncWorkflow")
    after_late_start = index.executions["wf-wt-1"]
    assert after_late_start.status == WorkflowExecutionStatus.CANCELED

    await wt.note_schedule_upserted("sched-wt-1", "platform.ConnectionEntitySyncWorkflow", "15m")
    assert index.schedules["sched-wt-1"].paused is False

    await wt.note_schedule_paused("sched-wt-1", paused=True, note="operator pause")
    assert index.schedules["sched-wt-1"].paused is True
    assert index.schedules["sched-wt-1"].notes == "operator pause"

    await wt.note_schedule_deleted("sched-wt-1")
    assert "sched-wt-1" not in index.schedules

    index.fail_writes = TransientError(
        code="WORKFLOW_INDEX_WRITE_ERROR", message="transient failure"
    )
    await wt.note_started("wf-wt-2", "energy.ReplayWorkflow")
    await wt.note_terminal("wf-wt-2", WorkflowExecutionStatus.TERMINATED)
    await wt.note_schedule_upserted("sched-wt-2", "energy.ReplayWorkflow", "5m")
    await wt.note_schedule_paused("sched-wt-2", paused=True, note="paused")
    await wt.note_schedule_deleted("sched-wt-2")


@pytest.mark.unit
def test_workflow_catalog_excludes_continuous_webhook_data_entities() -> None:
    now = datetime(2026, 12, 28, 16, 15, tzinfo=UTC)
    conn = ConnectionSpec.create(
        slug="sap-mixed",
        name="SAP Mixed",
        category="ERP",
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://localhost:9100/sap",
        auth_type=ConnectionAuthType.NONE,
        now_utc=now,
    ).unwrap()
    scheduled_ent = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="TariffSchedules",
        canonical_entity_type="tariff_schedule",
        sync_mode=SyncMode.SCHEDULED,
        schedule_interval="15m",
        now_utc=now,
    ).unwrap()
    webhook_ent = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="BillingNotices",
        canonical_entity_type="billing_notice",
        sync_mode=SyncMode.WEBHOOK,
        now_utc=now,
    ).unwrap()
    owned_premise_ent = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="Premises",
        canonical_entity_type="premise",
        sync_mode=SyncMode.SCHEDULED,
        schedule_interval="15m",
        now_utc=now,
    ).unwrap()
    conn_repo = InMemoryConnectionRepo()
    conn_repo.connections[conn.id] = conn
    conn_repo.entities[scheduled_ent.id] = scheduled_ent
    conn_repo.entities[webhook_ent.id] = webhook_ent
    conn_repo.entities[owned_premise_ent.id] = owned_premise_ent

    app = create_app(
        settings=RuntimeSettings.from_env(
            {"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_MODULES": "energy"}
        ),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_VIEWER}),
            platform_ops_store=StubOpsStore(),
            workflow_ops=OfflineTemporalOps(),
            workflow_index=InMemoryWorkflowIndex(),
            connection_repo=cast(ConnectionRepositoryPort, conn_repo),
        ),
    )
    resp = TestClient(app).get("/api/v1/workflows/catalog", headers={"Authorization": "Bearer tok"})
    assert resp.status_code == 200
    items = resp.json()["items"]
    entity_ids = {item["connection_entity_id"] for item in items}
    assert scheduled_ent.id in entity_ids
    assert webhook_ent.id not in entity_ids
    assert owned_premise_ent.id not in entity_ids
    assert any(item["workflow_type"] == "energy.PremiseSyncWorkflow" for item in items)
