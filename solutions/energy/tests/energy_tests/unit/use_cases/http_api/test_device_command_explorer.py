"""API tests for Device Commands Data Explorer detail and PII masking."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from audit import PlatformAuditAction
from connections import ConnectionProtocol
from energy.domain.models import (
    CommandResponseMode,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectReasonCode,
    HesDispatchMode,
)

from ._energy_fakes import build_energy_operations_client


@pytest.mark.unit
def test_data_explorer_exposes_device_commands_detail() -> None:
    client, harness, energy_store, platform_store, _, _, _ = build_energy_operations_client()
    viewer_tok = harness.mint_token("usr_viewer")
    now = datetime.now(UTC)

    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-EXP-1",
        source_system="oracle_mdm",
        source_transport=ConnectionProtocol.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=ConnectionProtocol.WEBHOOK,
        expires_at_utc=now + timedelta(hours=4),
        total_count=1,
        temporal_workflow_id="wf-exp-1",
        now_utc=now,
    ).unwrap()
    energy_store.device_command_batches[batch.id] = batch

    cmd = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-CMD-1",
            meter_serial="MTR-9001",
            account_number="ACC-9001",
            expires_at_utc=now + timedelta(hours=4),
        )
        .unwrap()
        .mark_terminal(
            status=DeviceCommandStatus.SUCCEEDED,
            reason_code=DisconnectReasonCode.HES_DISCONNECTED,
            detail="Contactor opened",
            completed_at_utc=now + timedelta(seconds=5),
            dispatched_at_utc=now + timedelta(seconds=1),
            hes_vendor="landis_gyr",
            hes_transport=ConnectionProtocol.REST,
            hes_dispatch_mode=HesDispatchMode.SYNC_TERMINAL,
            rule_evaluation_json={"meter_serial": "MTR-9001", "effective_life_support": False},
        )
        .unwrap()
    )
    energy_store.device_commands[cmd.id] = cmd

    entities = client.get(
        "/api/v1/data/entities",
        headers={"Authorization": f"Bearer {viewer_tok}"},
    )
    assert entities.status_code == 200
    entity_keys = {e["entity_key"]: e["total_count"] for e in entities.json()["entities"]}
    assert entity_keys["device_commands"] == 1

    records = client.get(
        "/api/v1/data/entities/device_commands/records",
        params={"q": "MTR-9001"},
        headers={"Authorization": f"Bearer {viewer_tok}"},
    )
    assert records.status_code == 200
    assert records.json()["total_count"] == 1
    assert records.json()["rows"][0]["meter_serial"] == "MTR-9001"

    detail = client.get(
        f"/api/v1/data/entities/device_commands/records/{cmd.id}",
        headers={"Authorization": f"Bearer {viewer_tok}"},
    )
    assert detail.status_code == 200
    detail_body = detail.json()
    assert detail_body["pii_masked"] is True
    assert detail_body["data"]["outcome_reason_code"] == "HES_DISCONNECTED"
    assert detail_body["data"]["account_number"] is None
    assert detail_body["data"]["rule_evaluation_json"] is None

    pii_tok = harness.mint_token("usr_replay_admin")
    unmasked_detail = client.get(
        f"/api/v1/data/entities/device_commands/records/{cmd.id}",
        headers={"Authorization": f"Bearer {pii_tok}"},
    )
    assert unmasked_detail.status_code == 200
    unmasked_body = unmasked_detail.json()
    assert unmasked_body["pii_masked"] is False
    assert unmasked_body["data"]["account_number"] == "ACC-9001"
    assert unmasked_body["data"]["rule_evaluation_json"]["meter_serial"] == "MTR-9001"
    assert any(
        e.action == PlatformAuditAction.PII_RECORD_VIEW.value and e.resource_id == cmd.id
        for e in platform_store.audit_entries
    )
