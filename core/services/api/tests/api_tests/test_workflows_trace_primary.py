"""Unit tests for Trace-Primary workflow detail resolution and first-class error handling."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import ApiRuntime
from authz import PlatformCapability
from config import RuntimeSettings
from delivery_ledger import DeliveryLedgerEntry, DeliveryStatus
from http_api import WorkflowPipelineContext
from seedwork import ConnectionProtocol, DomainError, NotFoundError, Result, TransientError
from temporal import WorkflowExecutionDetail

from ._workflow_test_fakes import StubAuthzRuntime, StubOpsStore, StubWorkflowOps


class _FailingWorkflowOps(StubWorkflowOps):
    """WorkflowOpsPort stub returning a configured DomainError on get_workflow_detail."""

    def __init__(self, *, detail_error: DomainError) -> None:
        super().__init__()
        self._detail_error = detail_error

    async def get_workflow_detail(
        self, *, workflow_id: str, run_id: str | None = None
    ) -> Result[WorkflowExecutionDetail, DomainError]:
        _ = (workflow_id, run_id)
        return Result.fail(self._detail_error)


def _durable_trace_context() -> WorkflowPipelineContext:
    now = datetime(2026, 12, 26, 9, 0, tzinfo=UTC)
    dlv = DeliveryLedgerEntry(
        id="ig_dlv_trace_001",
        idempotency_key="idem:trace:001",
        target_system="downstream_app",
        transport=ConnectionProtocol.REST,
        entity_type="BATCH",
        entity_id="ig_bat_001",
        contains_pii=False,
        trace_id="ig_trc_durable_001",
        correlation_id="ext-corr-001",
        status=DeliveryStatus.FAILED,
        attempt_count=2,
        http_status_code=502,
        external_ack_id=None,
        payload_sha256="a" * 64,
        outbound_payload_uri=None,
        error_code="UPSTREAM_502",
        error_detail="Bad Gateway",
        record_count=10,
        created_at_utc=now,
        updated_at_utc=now,
        delivered_at_utc=None,
    )
    return WorkflowPipelineContext(
        trace_id="ig_trc_durable_001",
        correlation_id="ext-corr-001",
        deliveries=(dlv,),
    )


@pytest.mark.unit
def test_workflow_detail_resolves_from_trace_ledger_when_temporal_archived() -> None:
    app = create_app(
        RuntimeSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_VIEWER}),
            platform_ops_store=StubOpsStore(pipeline_context=_durable_trace_context()),
            workflow_ops=_FailingWorkflowOps(
                detail_error=NotFoundError(
                    code="WORKFLOW_NOT_FOUND",
                    message="Workflow archived in Temporal.",
                )
            ),
        ),
    )
    resp = TestClient(app).get(
        "/api/v1/workflows/sync-run:ext-corr-001",
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["trace_id"] == "ig_trc_durable_001"
    assert body["correlation_id"] == "ext-corr-001"
    assert body["summary"]["status"] == "FAILED"
    assert body["summary"]["run_id"] == "ig_trc_durable_001"
    assert len(body["deliveries"]) == 1
    assert body["deliveries"][0]["trace_id"] == "ig_trc_durable_001"


@pytest.mark.unit
def test_workflow_detail_returns_404_when_neither_trace_nor_temporal_exists() -> None:
    app = create_app(
        RuntimeSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_VIEWER}),
            platform_ops_store=StubOpsStore(pipeline_context=WorkflowPipelineContext()),
            workflow_ops=_FailingWorkflowOps(
                detail_error=NotFoundError(
                    code="WORKFLOW_NOT_FOUND",
                    message="Workflow execution not found.",
                )
            ),
        ),
    )
    resp = TestClient(app).get(
        "/api/v1/workflows/unknown-wf-999",
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 404
    assert resp.json()["detail"]["code"] == "WORKFLOW_NOT_FOUND"


@pytest.mark.unit
def test_workflow_detail_surfaces_temporal_transient_error_without_silent_fallback() -> None:
    app = create_app(
        RuntimeSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_VIEWER}),
            platform_ops_store=StubOpsStore(pipeline_context=_durable_trace_context()),
            workflow_ops=_FailingWorkflowOps(
                detail_error=TransientError(
                    code="TEMPORAL_UNAVAILABLE",
                    message="Temporal gRPC deadline exceeded.",
                )
            ),
        ),
    )
    resp = TestClient(app).get(
        "/api/v1/workflows/sync-run:ext-corr-001",
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 503
    assert resp.json()["detail"]["code"] == "TEMPORAL_UNAVAILABLE"
