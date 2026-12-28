"""Unit tests verifying STREAM_DIRECT SyncRun detail inspection requires zero Temporal RPCs."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import ApiRuntime
from connections import ExecutionEngine, SyncRun, SyncTriggerType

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
