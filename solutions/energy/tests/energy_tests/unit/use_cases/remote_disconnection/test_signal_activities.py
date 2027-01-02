"""Unit tests for RemoteDisconnectActivities payment signals and Step 2 inbound responses."""

from __future__ import annotations

from collections.abc import Sequence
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
from energy.use_cases.remote_disconnection.workflow import (
    WORKFLOW_REMOTE_DISCONNECT,
    WORKFLOW_REMOTE_DISCONNECT_RESPONSE,
    PaymentClearedSignal,
    ProcessDisconnectResponseInput,
    ProcessPaymentSignalsRequestDto,
    RemoteDisconnectInboundOutcome,
    RemoteDisconnectResponseWorkflowInput,
)
from ingress import InboundDisposition, InboundMessage, InboundTransport
from seedwork import DomainError, Result, TransientError

from ..profile_read._fakes_async import InMemoryWorkflowLinkRepo
from ._harness import (
    FakeMdmResultPort,
    build_disconnect_activities,
)
from ._repos import InMemoryDeviceCommandRepo, InMemoryRawEventRepo


@pytest.mark.unit
async def test_late_hes_callback_recorded_without_mutating_terminal_command() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    cmd_repo = InMemoryDeviceCommandRepo()
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-LATE-1",
        source_system="oracle_mdm",
        source_transport=ConnectionProtocol.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=ConnectionProtocol.WEBHOOK,
        callback_target="https://mdm.example.com/cb",
        expires_at_utc=now + timedelta(hours=1),
        total_count=1,
        now_utc=now,
    ).unwrap()
    (await cmd_repo.save_batch(batch)).unwrap()
    expired_cmd = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-LATE-1",
            meter_serial="M-LATE-1",
            expires_at_utc=now + timedelta(hours=1),
        )
        .unwrap()
        .mark_terminal(
            status=DeviceCommandStatus.EXPIRED,
            reason_code=DisconnectReasonCode.EXPIRED_AWAITING_HES,
            detail="Expired",
            completed_at_utc=now + timedelta(hours=1),
        )
        .unwrap()
    )
    (await cmd_repo.save_commands((expired_cmd,))).unwrap()
    activities = build_disconnect_activities(command_repo=cmd_repo)

    outcomes = await activities.process_inbound_batch(
        (
            InboundMessage(
                raw_event_id="ig_raw_late_1",
                trace_id="trace-late-1",
                source_system="landis_gyr",
                handler_key="energy.remote_disconnect.response",
                event_type="energy.remote_disconnect.response",
                transport=InboundTransport.WEBHOOK,
                payload={
                    "command_id": expired_cmd.id,
                    "status": "SUCCEEDED",
                    "detail": "Late HES confirmation",
                },
                payload_sha256="a" * 64,
                payload_bytes=64,
                received_at_utc=now + timedelta(hours=2),
                external_correlation_id="cor-late-1",
            ),
        )
    )
    assert len(outcomes) == 1
    assert outcomes[0].disposition is InboundDisposition.PROCESSED
    persisted = await cmd_repo.get_command_by_id(expired_cmd.id)
    assert persisted is not None
    assert persisted.status is DeviceCommandStatus.EXPIRED
    assert persisted.late_callback_json is not None
    assert persisted.late_callback_json["status"] == "SUCCEEDED"


@pytest.mark.unit
async def test_streaming_retry_completes_mdm_callback_without_late_corruption() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    cmd_repo = InMemoryDeviceCommandRepo()
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-STRM-RETRY-1",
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
    c1 = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-SR-1",
            meter_serial="M-SR-1",
            expires_at_utc=now + timedelta(hours=2),
        )
        .unwrap()
        .mark_terminal(
            status=DeviceCommandStatus.SUCCEEDED,
            reason_code=DisconnectReasonCode.HES_DISCONNECTED,
            detail="Disconnected before transient MDM 503",
            completed_at_utc=now,
        )
        .unwrap()
    )
    (await cmd_repo.save_commands((c1,))).unwrap()
    mdm_cb = FakeMdmResultPort()
    activities = build_disconnect_activities(
        command_repo=cmd_repo,
        mdm_result_port=mdm_cb,
    )
    outcomes = await activities.process_inbound_batch(
        (
            InboundMessage(
                raw_event_id="ig_raw_sr_1",
                trace_id="trace-sr-1",
                source_system="landis_gyr",
                handler_key="energy.remote_disconnect.response",
                event_type="energy.remote_disconnect.response",
                transport=InboundTransport.WEBHOOK,
                payload={"command_id": c1.id, "status": "SUCCEEDED"},
                payload_sha256="b" * 64,
                payload_bytes=48,
                received_at_utc=now + timedelta(seconds=5),
                external_correlation_id="cor-sr-1",
            ),
        )
    )
    assert outcomes[0].disposition is InboundDisposition.PROCESSED
    refreshed_c1 = await cmd_repo.get_command_by_id(c1.id)
    assert refreshed_c1 is not None
    assert refreshed_c1.mdm_callback_delivery_id is not None
    assert refreshed_c1.late_callback_json is None
    assert [ek for ek, _, _ in mdm_cb.deliveries] == ["COMMAND_RESULT"]


@pytest.mark.unit
async def test_process_payment_signals_resolves_by_meter_serial() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    cmd_repo = InMemoryDeviceCommandRepo()
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-PAY-SERIAL",
        source_system="oracle_mdm",
        source_transport=ConnectionProtocol.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=ConnectionProtocol.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        now_utc=now,
    ).unwrap()
    (await cmd_repo.save_batch(batch)).unwrap()
    c1 = DeviceCommand.create(
        batch_id=batch.id,
        external_command_id="EXT-PS-1",
        meter_serial="M-PS-1",
        expires_at_utc=now + timedelta(hours=2),
    ).unwrap()
    (await cmd_repo.save_commands((c1,))).unwrap()
    activities = build_disconnect_activities(command_repo=cmd_repo)
    res = await activities.process_payment_signals(
        ProcessPaymentSignalsRequestDto(
            batch_id=batch.id,
            correlation_id="cor-ps-1",
            payment_signals=(
                PaymentClearedSignal(meter_serial="M-PS-1", payment_reference="PAY-SER-1"),
            ),
            now_utc=(now + timedelta(seconds=10)).isoformat(),
        )
    )
    assert res.processed_payment_signals == 1
    saved_c1 = await cmd_repo.get_command_by_id(c1.id)
    assert saved_c1 is not None and saved_c1.status is DeviceCommandStatus.SKIPPED


@pytest.mark.unit
async def test_inbound_response_correlates_via_secondary_key_fallback() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    cmd_repo = InMemoryDeviceCommandRepo()
    raw_repo = InMemoryRawEventRepo()
    link_repo = InMemoryWorkflowLinkRepo()
    mdm_cb = FakeMdmResultPort()

    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-SECKEY-1",
        source_system="oracle_mdm",
        source_transport=ConnectionProtocol.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=ConnectionProtocol.WEBHOOK,
        callback_target="https://mdm.example.com/cb",
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        temporal_workflow_id="wf-disc-sec-1",
        trace_id="trace-sec-1",
        now_utc=now,
    ).unwrap()
    (await cmd_repo.save_batch(batch)).unwrap()
    cmd = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-SEC-1",
            meter_serial="M-SEC-1",
            expires_at_utc=now + timedelta(hours=2),
        )
        .unwrap()
        .mark_dispatched_async(
            hes_vendor="landis_gyr",
            hes_connection_id=None,
            hes_transport=ConnectionProtocol.REST,
            hes_device_id="DEV-SEC-1",
            hes_command_id="hes-sec-1",
            hes_delivery_ledger_id=None,
            dispatched_at_utc=now,
        )
        .unwrap()
    )
    (await cmd_repo.save_commands((cmd,))).unwrap()

    link = WorkflowLink.create(
        module_name=ENERGY_MODULE_NAME,
        root_workflow_id="wf-disc-sec-1",
        parent_workflow_id="wf-disc-sec-1",
        parent_workflow_type=WORKFLOW_REMOTE_DISCONNECT,
        child_workflow_type=WORKFLOW_REMOTE_DISCONNECT_RESPONSE,
        correlation_key="landis_gyr:hes-sec-1",
        secondary_key=cmd.id,
        item_label=cmd.meter_serial,
        waiting_on_label="landis_gyr",
        root_trace_id="trace-sec-1",
        vendor="landis_gyr",
        expires_at_utc=now + timedelta(hours=2),
        clock=lambda: now,
    )
    (await link_repo.register_links((link,))).unwrap()

    # Inbound payload only specifies command_id (no hes_command_id) -> binds via secondary_key!
    raw_repo.seed_json(
        "ig_raw_sec_cb_1",
        {
            "source_system": "landis_gyr",
            "command_id": cmd.id,
            "status": "SUCCEEDED",
            "detail": "Relay opened",
        },
        received_at=now + timedelta(seconds=30),
    )

    activities = build_disconnect_activities(
        command_repo=cmd_repo,
        raw_event_repo=raw_repo,
        mdm_result_port=mdm_cb,
        workflow_link_repo=link_repo,
        clock=lambda: now + timedelta(seconds=30),
    )
    out = await activities.process_inbound_response(
        ProcessDisconnectResponseInput(
            child_workflow_id="wf-disc-resp-sec-1",
            child_workflow_type=WORKFLOW_REMOTE_DISCONNECT_RESPONSE,
            request=RemoteDisconnectResponseWorkflowInput(
                raw_event_id="ig_raw_sec_cb_1",
                trace_id="trace-resp-sec-1",
                endpoint_slug="hes-disconnect-responses",
            ),
        )
    )
    assert out.outcome == RemoteDisconnectInboundOutcome.SUCCESS.value
    assert out.parent_workflow_id == "wf-disc-sec-1"
    assert link_repo.links[0].status is WorkflowLinkStatus.COMPLETED
    saved_cmd = await cmd_repo.get_command_by_id(cmd.id)
    assert saved_cmd is not None and saved_cmd.status is DeviceCommandStatus.SUCCEEDED
    saved_batch = await cmd_repo.get_batch_by_id(batch.id)
    assert saved_batch is not None and saved_batch.status is DeviceCommandBatchStatus.COMPLETED
    assert [ek for ek, _, _ in mdm_cb.deliveries] == ["AGGREGATED_FINAL"]


@pytest.mark.unit
async def test_inbound_batch_isolates_retryable_save_failure_per_message() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)

    class _FailSecondCommandRepo(InMemoryDeviceCommandRepo):
        def __init__(self, fail_command_id: str) -> None:
            super().__init__()
            self._fail_command_id = fail_command_id

        async def save_commands(
            self, commands: Sequence[DeviceCommand]
        ) -> Result[tuple[DeviceCommand, ...], DomainError]:
            if any(c.id == self._fail_command_id for c in commands):
                return Result.fail(TransientError(code="DB_DEADLOCK", message="Transient DB fault"))
            return await super().save_commands(commands)

    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-ISO-1",
        source_system="oracle_mdm",
        source_transport=ConnectionProtocol.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=ConnectionProtocol.WEBHOOK,
        callback_target="https://mdm.example.com/cb",
        expires_at_utc=now + timedelta(hours=2),
        total_count=2,
        now_utc=now,
    ).unwrap()
    c1 = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-ISO-1",
            meter_serial="M-ISO-1",
            expires_at_utc=now + timedelta(hours=2),
        )
        .unwrap()
        .mark_dispatched_async(
            hes_vendor="landis_gyr",
            hes_connection_id=None,
            hes_transport=ConnectionProtocol.REST,
            hes_device_id="DEV-ISO-1",
            hes_command_id="hes-iso-1",
            hes_delivery_ledger_id=None,
            dispatched_at_utc=now,
        )
        .unwrap()
    )
    c2 = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-ISO-2",
            meter_serial="M-ISO-2",
            expires_at_utc=now + timedelta(hours=2),
        )
        .unwrap()
        .mark_dispatched_async(
            hes_vendor="landis_gyr",
            hes_connection_id=None,
            hes_transport=ConnectionProtocol.REST,
            hes_device_id="DEV-ISO-2",
            hes_command_id="hes-iso-2",
            hes_delivery_ledger_id=None,
            dispatched_at_utc=now,
        )
        .unwrap()
    )
    cmd_repo = _FailSecondCommandRepo(fail_command_id=c2.id)
    (await cmd_repo.create_batch_with_commands(batch, (c1, c2))).unwrap()

    activities = build_disconnect_activities(
        command_repo=cmd_repo,
        clock=lambda: now + timedelta(seconds=10),
    )
    outcomes = await activities.process_inbound_batch(
        (
            InboundMessage(
                raw_event_id="ig_raw_iso_1",
                trace_id="trace-iso-1",
                source_system="landis_gyr",
                handler_key="energy.remote_disconnect.response",
                event_type="energy.remote_disconnect.response",
                transport=InboundTransport.KAFKA,
                payload={"command_id": c1.id, "status": "SUCCEEDED"},
                payload_sha256="c" * 64,
                payload_bytes=40,
                received_at_utc=now + timedelta(seconds=10),
            ),
            InboundMessage(
                raw_event_id="ig_raw_iso_2",
                trace_id="trace-iso-2",
                source_system="landis_gyr",
                handler_key="energy.remote_disconnect.response",
                event_type="energy.remote_disconnect.response",
                transport=InboundTransport.KAFKA,
                payload={"command_id": c2.id, "status": "SUCCEEDED"},
                payload_sha256="d" * 64,
                payload_bytes=40,
                received_at_utc=now + timedelta(seconds=10),
            ),
        )
    )
    assert len(outcomes) == 2
    assert outcomes[0].disposition is InboundDisposition.PROCESSED
    assert outcomes[1].disposition is InboundDisposition.RETRYABLE_ERROR
    saved_c1 = await cmd_repo.get_command_by_id(c1.id)
    saved_c2 = await cmd_repo.get_command_by_id(c2.id)
    assert saved_c1 is not None and saved_c1.status is DeviceCommandStatus.SUCCEEDED
    assert saved_c2 is not None and saved_c2.status is DeviceCommandStatus.DISPATCHED_ASYNC
