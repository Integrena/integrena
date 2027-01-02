"""Unit tests for RemoteDisconnectActivities finalization, cancellation, and expiry sweep."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from connections.domain import ConnectionProtocol
from correlation import WorkflowLink, WorkflowLinkStatus
from energy.domain.models import (
    ENERGY_MODULE_NAME,
    CommandResponseMode,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandBatchStatus,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectReasonCode,
)
from energy.use_cases.remote_disconnection.activities import handle_expired_disconnect_links
from energy.use_cases.remote_disconnection.workflow import (
    WORKFLOW_REMOTE_DISCONNECT,
    WORKFLOW_REMOTE_DISCONNECT_RESPONSE,
    DisconnectWorkflowOutcomeStatus,
    FinalizationReason,
    FinalizeDisconnectBatchRequestDto,
)

from ..profile_read._fakes_async import InMemoryWorkflowLinkRepo
from ._harness import (
    FakeHesCommandPort,
    FakeMdmResultPort,
    build_disconnect_activities,
)
from ._repos import InMemoryDeviceCommandRepo


@pytest.mark.unit
async def test_finalize_streaming_sweeps_missing_command_results() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    cmd_repo = InMemoryDeviceCommandRepo()
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-STRM-SWEEP",
        source_system="oracle_mdm",
        source_transport=ConnectionProtocol.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.STREAMING,
        callback_transport=ConnectionProtocol.WEBHOOK,
        callback_target="https://mdm.example.com/cb",
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        now_utc=now,
    ).unwrap()
    (await cmd_repo.save_batch(batch)).unwrap()
    c2 = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-SR-2",
            meter_serial="M-SR-2",
            expires_at_utc=now + timedelta(hours=2),
        )
        .unwrap()
        .mark_terminal(
            status=DeviceCommandStatus.SKIPPED,
            reason_code=DisconnectReasonCode.SKIPPED_PAYMENT_RECEIVED,
            detail="Paid before transient MDM 503",
            completed_at_utc=now,
        )
        .unwrap()
    )
    (await cmd_repo.save_commands((c2,))).unwrap()
    mdm_cb = FakeMdmResultPort()
    activities = build_disconnect_activities(
        command_repo=cmd_repo,
        mdm_result_port=mdm_cb,
    )
    fin_res = await activities.finalize_disconnect_batch(
        FinalizeDisconnectBatchRequestDto(
            batch_id=batch.id,
            policy_key=batch.policy_key,
            correlation_id="cor-sr-2",
            now_utc=(now + timedelta(seconds=10)).isoformat(),
            finalization_reason=FinalizationReason.DISPATCH_COMPLETED,
        )
    )
    assert fin_res.result_delivered is True
    assert [ek for ek, _, _ in mdm_cb.deliveries] == ["COMMAND_RESULT", "BATCH_COMPLETED"]
    refreshed_c2 = await cmd_repo.get_command_by_id(c2.id)
    assert refreshed_c2 is not None
    assert refreshed_c2.mdm_callback_delivery_id is not None


@pytest.mark.unit
async def test_finalize_dispatch_completed_leaves_async_batch_awaiting_hes() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    cmd_repo = InMemoryDeviceCommandRepo()
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-AWAIT-1",
        source_system="oracle_mdm",
        source_transport=ConnectionProtocol.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=ConnectionProtocol.WEBHOOK,
        callback_target="https://mdm.example.com/cb",
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        now_utc=now,
    ).unwrap()
    (await cmd_repo.save_batch(batch)).unwrap()
    async_cmd = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-AW-1",
            meter_serial="M-AW-1",
            expires_at_utc=now + timedelta(hours=2),
        )
        .unwrap()
        .mark_dispatched_async(
            hes_vendor="landis_gyr",
            hes_connection_id=None,
            hes_transport=ConnectionProtocol.REST,
            hes_device_id="DEV-AW-1",
            hes_command_id="hes-aw-1",
            hes_delivery_ledger_id=None,
            dispatched_at_utc=now,
        )
        .unwrap()
    )
    (await cmd_repo.save_commands((async_cmd,))).unwrap()
    mdm_cb = FakeMdmResultPort()
    activities = build_disconnect_activities(command_repo=cmd_repo, mdm_result_port=mdm_cb)

    fin_res = await activities.finalize_disconnect_batch(
        FinalizeDisconnectBatchRequestDto(
            batch_id=batch.id,
            policy_key=batch.policy_key,
            correlation_id="cor-aw-1",
            now_utc=(now + timedelta(seconds=5)).isoformat(),
            finalization_reason=FinalizationReason.DISPATCH_COMPLETED,
        )
    )
    assert fin_res.status == DisconnectWorkflowOutcomeStatus.AWAITING_HES_RESPONSES.value
    assert fin_res.awaiting_hes_count == 1
    assert fin_res.result_delivered is False
    assert mdm_cb.deliveries == []


@pytest.mark.unit
async def test_finalize_flushes_over_200_commands_in_chunks() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    cmd_repo = InMemoryDeviceCommandRepo()
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-BIG-FIN",
        source_system="oracle_mdm",
        source_transport=ConnectionProtocol.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=ConnectionProtocol.WEBHOOK,
        callback_target="https://mdm.example.com/cb",
        expires_at_utc=now + timedelta(hours=1),
        total_count=205,
        now_utc=now,
    ).unwrap()
    (await cmd_repo.save_batch(batch)).unwrap()
    cmds = tuple(
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id=f"EXT-BF-{i}",
            meter_serial=f"M-BF-{i}",
            expires_at_utc=now + timedelta(hours=1),
        ).unwrap()
        for i in range(205)
    )
    (await cmd_repo.save_commands(cmds)).unwrap()
    activities = build_disconnect_activities(command_repo=cmd_repo)
    fin = await activities.finalize_disconnect_batch(
        FinalizeDisconnectBatchRequestDto(
            batch_id=batch.id,
            policy_key=batch.policy_key,
            correlation_id="cor-bf-1",
            now_utc=(now + timedelta(hours=2)).isoformat(),
            finalization_reason=FinalizationReason.CANCELLED,
            cancel_reason="Operator storm cancellation",
        )
    )
    assert fin.cancelled_count == 205
    assert fin.status == DeviceCommandBatchStatus.CANCELLED.value


@pytest.mark.unit
async def test_finalize_cancelled_marks_waiting_workflow_links_cancelled() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    cmd_repo = InMemoryDeviceCommandRepo()
    link_repo = InMemoryWorkflowLinkRepo()
    hes_port = FakeHesCommandPort()
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-CAN-LNK",
        source_system="oracle_mdm",
        source_transport=ConnectionProtocol.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=ConnectionProtocol.WEBHOOK,
        callback_target="https://mdm.example.com/cb",
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        temporal_workflow_id="wf-disc-can-lnk",
        now_utc=now,
    ).unwrap()
    (await cmd_repo.save_batch(batch)).unwrap()
    async_cmd = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-CL-1",
            meter_serial="M-CL-1",
            expires_at_utc=now + timedelta(hours=2),
        )
        .unwrap()
        .mark_dispatched_async(
            hes_vendor="landis_gyr",
            hes_connection_id=None,
            hes_transport=ConnectionProtocol.REST,
            hes_device_id="DEV-CL-1",
            hes_command_id="hes-cl-1",
            hes_delivery_ledger_id=None,
            dispatched_at_utc=now,
        )
        .unwrap()
    )
    (await cmd_repo.save_commands((async_cmd,))).unwrap()
    link = WorkflowLink.create(
        module_name=ENERGY_MODULE_NAME,
        root_workflow_id="wf-disc-can-lnk",
        parent_workflow_id="wf-disc-can-lnk",
        parent_workflow_type=WORKFLOW_REMOTE_DISCONNECT,
        child_workflow_type=WORKFLOW_REMOTE_DISCONNECT_RESPONSE,
        correlation_key="landis_gyr:hes-cl-1",
        secondary_key=async_cmd.id,
        item_label="M-CL-1",
        waiting_on_label="landis_gyr",
        expires_at_utc=now + timedelta(hours=2),
        clock=lambda: now,
    )
    (await link_repo.register_links((link,))).unwrap()

    activities = build_disconnect_activities(
        command_repo=cmd_repo,
        hes_command_port=hes_port,
        workflow_link_repo=link_repo,
    )
    fin = await activities.finalize_disconnect_batch(
        FinalizeDisconnectBatchRequestDto(
            batch_id=batch.id,
            policy_key=batch.policy_key,
            correlation_id="cor-cl-1",
            now_utc=(now + timedelta(minutes=5)).isoformat(),
            finalization_reason=FinalizationReason.CANCELLED,
            cancel_reason="Storm alert",
        )
    )
    assert fin.status == DeviceCommandBatchStatus.CANCELLED.value
    assert fin.cancelled_count == 1
    assert len(hes_port.cancelled) == 1
    assert link_repo.links[0].status is WorkflowLinkStatus.CANCELLED


@pytest.mark.unit
async def test_expiry_handler_expires_overdue_commands_finalizes_batch() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    cmd_repo = InMemoryDeviceCommandRepo()
    hes_port = FakeHesCommandPort()
    mdm_cb = FakeMdmResultPort()
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-EXP-SWEEP",
        source_system="oracle_mdm",
        source_transport=ConnectionProtocol.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=ConnectionProtocol.WEBHOOK,
        callback_target="https://mdm.example.com/cb",
        expires_at_utc=now + timedelta(hours=1),
        total_count=1,
        temporal_workflow_id="wf-disc-exp-sweep",
        trace_id="trace-exp-sweep",
        now_utc=now,
    ).unwrap()
    (await cmd_repo.save_batch(batch)).unwrap()
    async_cmd = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-ES-1",
            meter_serial="M-ES-1",
            expires_at_utc=now + timedelta(hours=1),
        )
        .unwrap()
        .mark_dispatched_async(
            hes_vendor="landis_gyr",
            hes_connection_id=None,
            hes_transport=ConnectionProtocol.REST,
            hes_device_id="DEV-ES-1",
            hes_command_id="hes-es-1",
            hes_delivery_ledger_id=None,
            dispatched_at_utc=now,
        )
        .unwrap()
    )
    (await cmd_repo.save_commands((async_cmd,))).unwrap()
    expired_link = WorkflowLink.create(
        module_name=ENERGY_MODULE_NAME,
        root_workflow_id="wf-disc-exp-sweep",
        parent_workflow_id="wf-disc-exp-sweep",
        parent_workflow_type=WORKFLOW_REMOTE_DISCONNECT,
        child_workflow_type=WORKFLOW_REMOTE_DISCONNECT_RESPONSE,
        correlation_key="landis_gyr:hes-es-1",
        secondary_key=async_cmd.id,
        item_label="M-ES-1",
        waiting_on_label="landis_gyr",
        root_trace_id="trace-exp-sweep",
        status=WorkflowLinkStatus.EXPIRED,
        expires_at_utc=now + timedelta(hours=1),
        clock=lambda: now,
    )
    activities = build_disconnect_activities(
        command_repo=cmd_repo,
        hes_command_port=hes_port,
        mdm_result_port=mdm_cb,
    )
    count = await handle_expired_disconnect_links(
        activities=activities,
        expired_links=(expired_link,),
        now_utc=now + timedelta(hours=2),
    )
    assert count == 1
    assert len(hes_port.cancelled) == 1
    saved_cmd = await cmd_repo.get_command_by_id(async_cmd.id)
    assert saved_cmd is not None and saved_cmd.status is DeviceCommandStatus.EXPIRED
    saved_batch = await cmd_repo.get_batch_by_id(batch.id)
    assert saved_batch is not None and saved_batch.status is DeviceCommandBatchStatus.EXPIRED
    assert [ek for ek, _, _ in mdm_cb.deliveries] == ["AGGREGATED_FINAL"]
