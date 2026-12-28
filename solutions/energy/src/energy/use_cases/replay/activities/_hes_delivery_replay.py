"""Egress replay handler for Flow #5 HES outbound device-control commands."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime

from temporalio import activity

from connectors.runtime.outbound import DeviceControlCommand, HesConnectorRegistry
from delivery_ledger import DeliveryLedgerEntry
from energy.domain.models import DeviceCommandType, EnergyEntity
from energy.use_cases.replay.contracts import (
    ReplayWorkflowInput,
    ReplayWorkflowOutcomeDto,
)
from replay import REPLAY_ID_PREFIX, merge_json_override
from seedwork import JsonDict, ReplayKind, generate_id, utc_now
from temporal import raise_temporal_non_retryable_error
from temporal.errors import raise_temporal_for_domain_error


def _extract_non_empty_str(body: JsonDict, *keys: str) -> str:
    for key in keys:
        raw = body.get(key)
        if isinstance(raw, str) and raw.strip():
            return raw.strip()
    return ""


class HesCommandEgressReplayHandler:
    """Re-drives failed/retrying HES device-control deliveries via HesConnectorRegistry."""

    def __init__(
        self,
        *,
        hes_registry: HesConnectorRegistry | None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._hes_registry = hes_registry
        self._clock = clock

    @property
    def handler_name(self) -> str:
        return "hes_command"

    def can_handle(self, entry: DeliveryLedgerEntry) -> bool:
        if self._hes_registry is None:
            return False
        return self._hes_registry.resolve(entry.target_system).is_ok

    async def replay_entry(
        self, entry: DeliveryLedgerEntry, cmd: ReplayWorkflowInput
    ) -> ReplayWorkflowOutcomeDto:
        if self._hes_registry is None:
            raise_temporal_non_retryable_error(
                code="HES_REGISTRY_UNAVAILABLE",
                message="HesConnectorRegistry is not configured on ReplayActivities.",
            )
        conn_res = self._hes_registry.resolve(entry.target_system)
        if conn_res.is_err:
            raise_temporal_for_domain_error(conn_res.unwrap_err())
        connector = conn_res.unwrap()

        if activity.in_activity():
            activity.heartbeat(f"delivery_replay:hes:{entry.id}")

        merged = merge_json_override(entry.request_payload_json, cmd.payload_override)
        command_id = (
            _extract_non_empty_str(merged, "command_id", "id")
            or (entry.entity_id or "")
            or entry.id
        )
        meter_serial = _extract_non_empty_str(merged, "meter_serial", "meterSerial", "serial")
        hes_device_id = (
            _extract_non_empty_str(merged, "hes_device_id", "hesDeviceId", "device_id")
            or meter_serial
        )
        hes_endpoint_key = (
            _extract_non_empty_str(merged, "hes_endpoint_key", "endpoint_key") or "default"
        )
        raw_cmd_type = (
            _extract_non_empty_str(merged, "command_type", "commandType", "action").upper()
            or DeviceCommandType.REMOTE_DISCONNECT.value
        )
        if not meter_serial:
            raise_temporal_non_retryable_error(
                code="HES_REPLAY_PAYLOAD_INCOMPLETE",
                message=(
                    f"Delivery '{entry.id}' for HES '{entry.target_system}' lacks 'meter_serial' "
                    "in request_payload_json; pass payload_override with meter_serial to replay."
                ),
            )

        replay_suffix = cmd.trace_id or generate_id(REPLAY_ID_PREFIX)
        idempotency_key = (
            f"{entry.idempotency_key}:replay:{replay_suffix}"[:256]
            if cmd.payload_override
            else entry.idempotency_key
        )
        device_cmd = DeviceControlCommand(
            command_id=command_id,
            correlation_id=cmd.correlation_id or entry.correlation_id or replay_suffix,
            hes_vendor=entry.target_system,
            hes_endpoint_key=hes_endpoint_key,
            meter_serial=meter_serial,
            hes_device_id=hes_device_id,
            command_type=raw_cmd_type,
            requested_at_utc=self._clock(),
            idempotency_key=idempotency_key,
            entity_type=entry.entity_type or EnergyEntity.DEVICE_COMMAND.value,
        )
        ack_res = await connector.send_device_command(device_cmd)
        if ack_res.is_err:
            raise_temporal_for_domain_error(ack_res.unwrap_err())
        ack = ack_res.unwrap()
        return ReplayWorkflowOutcomeDto(
            replay_kind=ReplayKind.DELIVERY_REPLAY.value,
            target_id=cmd.target_id,
            status="COMPLETED",
            detail=(
                f"Re-sent HES '{entry.target_system}' {raw_cmd_type} command '{command_id}' "
                f"(ledger={ack.delivery_ledger_id}, ack={ack.external_request_id})"
            ),
            delivery_ledger_id=ack.delivery_ledger_id,
            external_ack_id=ack.external_request_id,
            promoted_row_count=max(1, entry.record_count),
        )


__all__ = ["HesCommandEgressReplayHandler"]
