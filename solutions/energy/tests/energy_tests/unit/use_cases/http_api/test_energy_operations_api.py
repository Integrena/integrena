"""API tests for Energy Operations remote device command batch listing and cancellation."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from connections import ConnectionProtocol
from energy.domain.models import (
    CommandResponseMode,
    DeviceCommandBatch,
    DeviceCommandBatchStatus,
    DeviceCommandType,
    EnergyAuditAction,
)

from ._energy_fakes import (
    InMemoryEnergyOpsStore,
    InMemoryPlatformOpsStore,
    build_energy_operations_client,
    build_energy_test_app,
)


@pytest.mark.unit
def test_cancel_command_batch_signals_temporal_workflow() -> None:
    (
        client,
        harness,
        energy_store,
        platform_store,
        _,
        cmd_repo,
        dispatcher,
    ) = build_energy_operations_client()
    op_tok = harness.mint_token("usr_operator")
    now = datetime.now(UTC)
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-B-10",
        source_system="oracle_mdm",
        source_transport=ConnectionProtocol.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=ConnectionProtocol.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=2,
        temporal_workflow_id="cmd-disconnect-wf-10",
        now_utc=now,
    ).unwrap()
    cmd_repo.batches[batch.id] = batch
    energy_store.device_command_batches[batch.id] = batch

    listed = client.get(
        "/api/v1/energy/command-batches",
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert listed.status_code == 200
    assert listed.json()["total_count"] == 1

    cancelled = client.post(
        f"/api/v1/energy/command-batches/{batch.id}/cancel",
        json={"reason": "Emergency storm halt"},
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert cancelled.status_code == 200
    assert cancelled.json()["signal_delivered"] is True
    assert dispatcher.signals == [
        (
            "cmd-disconnect-wf-10",
            "cancel_batch",
            {"reason": "Emergency storm halt", "requested_by": "usr_operator"},
        )
    ]
    assert any(
        e.action == EnergyAuditAction.DISCONNECT_BATCH_CANCEL.value
        for e in platform_store.audit_entries
    )

    terminal_batch = batch.transition(
        status=DeviceCommandBatchStatus.COMPLETED,
        succeeded_count=2,
        completed_at_utc=now + timedelta(minutes=1),
    ).unwrap()
    cmd_repo.batches[batch.id] = terminal_batch
    conflict = client.post(
        f"/api/v1/energy/command-batches/{batch.id}/cancel",
        json={"reason": "Too late"},
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert conflict.status_code == 409


@pytest.mark.unit
def test_energy_operations_router_returns_503_when_unavailable() -> None:
    _, harness, _, _, _, _, _ = build_energy_operations_client()
    op_tok = harness.mint_token("usr_operator")
    unavail_app = build_energy_test_app(
        authz_runtime=harness.authz_runtime,
        energy_ops_store=InMemoryEnergyOpsStore(),
        platform_ops_store=InMemoryPlatformOpsStore(),
        disconnect_policy_repo=None,
        device_command_repo=None,
    )
    unavail_client = TestClient(unavail_app)
    assert (
        unavail_client.post(
            "/api/v1/energy/command-batches/dbat_1/cancel",
            json={"reason": "Unavailable test"},
            headers={"Authorization": f"Bearer {op_tok}"},
        ).status_code
        == 503
    )


@pytest.mark.unit
def test_cancel_command_batch_rejects_blank_reason_before_signalling() -> None:
    (
        client,
        harness,
        energy_store,
        platform_store,
        _,
        cmd_repo,
        dispatcher,
    ) = build_energy_operations_client()
    op_tok = harness.mint_token("usr_operator")
    now = datetime.now(UTC)
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-B-BLANK",
        source_system="oracle_mdm",
        source_transport=ConnectionProtocol.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=ConnectionProtocol.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        temporal_workflow_id="cmd-disconnect-wf-blank",
        now_utc=now,
    ).unwrap()
    cmd_repo.batches[batch.id] = batch
    energy_store.device_command_batches[batch.id] = batch

    resp = client.post(
        f"/api/v1/energy/command-batches/{batch.id}/cancel",
        json={"reason": "     "},
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert resp.status_code == 422
    assert dispatcher.signals == []
    assert platform_store.audit_entries == []


@pytest.mark.unit
def test_cancel_command_batch_dispatches_worker_cancel_when_step1_completed() -> None:
    client, harness, energy_store, _, _, cmd_repo, dispatcher = build_energy_operations_client()
    dispatcher.signal_delivered = False
    op_tok = harness.mint_token("usr_operator")
    now = datetime.now(UTC)
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-B-GONE",
        source_system="oracle_mdm",
        source_transport=ConnectionProtocol.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=ConnectionProtocol.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        temporal_workflow_id="cmd-disconnect-wf-gone",
        now_utc=now,
    ).unwrap()
    cmd_repo.batches[batch.id] = batch
    energy_store.device_command_batches[batch.id] = batch

    resp = client.post(
        f"/api/v1/energy/command-batches/{batch.id}/cancel",
        json={"reason": "Emergency storm halt"},
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["workflow_id"] == f"cmd-cancel:{batch.id}"
    assert body["signal_delivered"] is True
    assert len(dispatcher.started) == 1
    assert dispatcher.started[0][0] == "energy.RemoteDisconnectWorkflow"
    assert dispatcher.started[0][2]["cancel_batch_id"] == batch.id
