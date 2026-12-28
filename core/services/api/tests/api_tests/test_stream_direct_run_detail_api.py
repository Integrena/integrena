"""Unit tests verifying STREAM_DIRECT SyncRun detail inspection requires zero Temporal RPCs."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import ApiRuntime
from audit import RawEventAudit
from connections import ExecutionEngine, SyncRun, SyncTriggerType
from http_api import WorkflowPipelineContext

from ._connection_test_fakes import InMemorySyncRunRepo
from ._fakes import InMemoryPlatformOpsStore, OidcTestHarness

_START = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


@pytest.mark.unit
def test_workflow_detail_resolves_stream_direct_run_without_temporal() -> None:
    oidc = OidcTestHarness()
    run_repo = InMemorySyncRunRepo()
    run = (
        SyncRun.queued(
            connection_entity_id="ig_ent_1",
            trigger_type=SyncTriggerType.WEBHOOK,
            correlation_id="corr-wh-1",
            trace_id="ig_trc_wh_1",
            execution_engine=ExecutionEngine.STREAM_DIRECT,
            temporal_workflow_id=None,
            now_utc=_START,
        )
        .mark_running()
        .mark_completed(
            records_fetched=10,
            records_synced=10,
            completed_at_utc=_START + timedelta(milliseconds=240),
        )
    )
    run_repo.runs[run.id] = run

    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            platform_ops_store=InMemoryPlatformOpsStore(),
            sync_run_repo=run_repo,
            workflow_ops=None,  # Explicitly unwired: proves ZERO Temporal RPCs!
        )
    )
    client = TestClient(app)
    headers = {"Authorization": f"Bearer {oidc.mint_token('usr_viewer')}"}

    resp = client.get(f"/api/v1/workflows/{run.id}", headers=headers)
    assert resp.status_code == 200
    body = resp.json()
    assert body["summary"]["workflow_id"] == run.id
    assert body["summary"]["run_id"] == "ig_trc_wh_1"
    assert body["summary"]["workflow_type"] == "StreamDirectWebhookSync"
    assert body["summary"]["task_queue"] == "stream-direct"
    assert body["summary"]["status"] == "COMPLETED"
    assert body["summary"]["execution_duration_ms"] == 240

    missing = client.get("/api/v1/workflows/ig_run_does_not_exist", headers=headers)
    assert missing.status_code == 404
    assert missing.json()["detail"]["code"] == "WORKFLOW_NOT_FOUND"


class _QuarantineContextOpsStore(InMemoryPlatformOpsStore):
    def __init__(self, ctx: WorkflowPipelineContext) -> None:
        super().__init__()
        self._ctx = ctx

    async def get_platform_workflow_context(
        self, *, workflow_id: str, workflow_type: str
    ) -> WorkflowPipelineContext:
        _ = (workflow_id, workflow_type)
        return self._ctx


@pytest.mark.unit
def test_workflow_detail_preserves_partial_status_with_quarantined_events() -> None:
    oidc = OidcTestHarness()
    run_repo = InMemorySyncRunRepo()
    run = (
        SyncRun.queued(
            connection_entity_id="ig_ent_1",
            trigger_type=SyncTriggerType.WEBHOOK,
            correlation_id="corr-wh-partial",
            trace_id="ig_trc_wh_partial",
            execution_engine=ExecutionEngine.STREAM_DIRECT,
            temporal_workflow_id=None,
            now_utc=_START,
        )
        .mark_running()
        .mark_partial(
            error_detail="MISSING_CONSUMER_KEYS: full_name required",
            records_fetched=3,
            records_synced=2,
            records_failed=1,
            completed_at_utc=_START + timedelta(milliseconds=180),
        )
    )
    run_repo.runs[run.id] = run
    quarantined = (
        RawEventAudit.received(
            source_system="sap-isu",
            event_type="consumer.updated",
            payload_sha256="a" * 64,
            payload_bytes=64,
            trace_id="ig_trc_poison_1",
            correlation_id="corr-wh-partial",
            http_status_code=202,
            request_payload_json={"account_number": "ACCT-BAD", "full_name": ""},
            received_at_utc=_START,
        )
        .unwrap()
        .mark_quarantined(
            reason_code="MISSING_CONSUMER_KEYS",
            processed_at_utc=_START + timedelta(milliseconds=120),
            http_status_code=422,
            response_payload_json={"error": "full_name required"},
        )
        .unwrap()
    )
    ops_store = _QuarantineContextOpsStore(
        WorkflowPipelineContext(
            trace_id="ig_trc_wh_partial",
            correlation_id="corr-wh-partial",
            quarantined_events=(quarantined,),
        )
    )
    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            platform_ops_store=ops_store,
            sync_run_repo=run_repo,
            workflow_ops=None,
        )
    )
    client = TestClient(app)
    headers = {"Authorization": f"Bearer {oidc.mint_token('usr_viewer')}"}

    resp = client.get(f"/api/v1/workflows/{run.id}", headers=headers)
    assert resp.status_code == 200
    body = resp.json()
    assert body["summary"]["status"] == "PARTIAL"
    assert len(body["quarantined_events"]) == 1
    assert body["quarantined_events"][0]["status"] == "QUARANTINED"
    assert body["quarantined_events"][0]["quarantine_reason_code"] == "MISSING_CONSUMER_KEYS"
    # Fail-closed PII masking for non-PII viewer
    assert body["quarantined_events"][0]["request_payload_json"] is None
