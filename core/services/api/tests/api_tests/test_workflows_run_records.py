"""SRP API tests for run-scoped batch_records_total and trace lineage serialization."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import (
    ApiRuntime,
    WorkflowPipelineBatchRecord,
    WorkflowPipelineContext,
)
from authz import PlatformCapability
from config import RuntimeSettings
from strace import TraceLineageItemDTO, TraceStatus

from ._workflow_test_fakes import StubAuthzRuntime, StubOpsStore, StubWorkflowOps


@pytest.mark.unit
def test_workflow_detail_serializes_batch_records_total_with_traces() -> None:
    now = datetime(2026, 12, 27, 14, 0, 0, tzinfo=UTC)
    ctx = WorkflowPipelineContext(
        trace_id="ig_trc_sync_200",
        correlation_id="sync:sap-isu:ig_run_1",
        batch_records=(
            WorkflowPipelineBatchRecord(
                entity_key="consumers",
                record_id="ig_cns_001",
                display_key="ACCT-0001",
                secondary_key="RESIDENTIAL",
                summary="CYCLE-01",
                status="ACTIVE",
            ),
        ),
        batch_records_total=200,
        traces=(
            TraceLineageItemDTO(
                trace_id="ig_trc_sync_200",
                parent_trace_id=None,
                original_trace_id="ig_trc_sync_200",
                correlation_id="sync:sap-isu:ig_run_1",
                status=TraceStatus.COMPLETED,
                primary_layer="trace",
                replay_count=0,
                created_at=now,
            ),
        ),
    )
    app = create_app(
        RuntimeSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_VIEWER}),
            platform_ops_store=StubOpsStore(pipeline_context=ctx),
            workflow_ops=StubWorkflowOps(
                detail_workflow_type="platform.ConnectionEntitySyncWorkflow"
            ),
        ),
    )
    resp = TestClient(app).get(
        "/api/v1/workflows/sync:ig_con_1:ig_ent_1:ig_run_1",
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["trace_id"] == "ig_trc_sync_200"
    assert body["batch_records_total"] == 200
    assert len(body["batch_records"]) == 1
    assert body["batch_records"][0]["entity_key"] == "consumers"
    assert body["batch_records"][0]["display_key"] == "ACCT-0001"
    assert len(body["traces"]) == 1
    assert body["traces"][0]["trace_id"] == "ig_trc_sync_200"
    assert body["traces"][0]["status"] == "COMPLETED"
