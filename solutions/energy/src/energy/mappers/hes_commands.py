"""Pure Energy DeviceCommand <-> Root-2 HES wire command payload & outcome mapper."""

from __future__ import annotations

from datetime import UTC, datetime

from connections import ConnectionProtocol
from connectors.runtime._hes_command_contracts import (
    HesWireCommandCancelRequest,
    HesWireCommandDispatchOutcome,
    HesWireCommandDispatchRequest,
)
from energy.domain.models import (
    DeviceCommand,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectReasonCode,
    EnergyEntity,
    HesDispatchMode,
)
from energy.domain.rules import classify_hes_terminal_outcome
from seedwork import JsonDict

_HES_COMMAND_REQUESTED_EVENT_TYPE = "hes.device_command.requested"
_HES_COMMAND_CANCEL_EVENT_TYPE = "hes.device_command.cancel"


def build_hes_dispatch_wire_request(
    *,
    batch_id: str,
    command: DeviceCommand,
    hes_vendor: str,
    hes_device_id: str,
    hes_connection_id: str | None,
    command_type: DeviceCommandType,
    correlation_id: str,
    expires_at_utc: datetime,
) -> HesWireCommandDispatchRequest:
    """Build domain-agnostic REST & Kafka HES dispatch wire payloads from a DeviceCommand."""
    clean_vendor = hes_vendor.strip().lower()
    exp_iso = expires_at_utc.astimezone(UTC).isoformat()
    rest_payload: JsonDict = {
        "command_id": command.id,
        "external_command_id": command.external_command_id,
        "batch_id": batch_id,
        "meter_serial": command.meter_serial,
        "hes_device_id": hes_device_id,
        "command_type": command_type.value,
        "expires_at_utc": exp_iso,
        "correlation_id": correlation_id,
    }
    kafka_payload: JsonDict = {
        "event_type": _HES_COMMAND_REQUESTED_EVENT_TYPE,
        **rest_payload,
        "hes_vendor": clean_vendor,
    }
    return HesWireCommandDispatchRequest(
        batch_id=batch_id,
        command_id=command.id,
        meter_serial=command.meter_serial,
        hes_vendor=clean_vendor,
        hes_connection_id=hes_connection_id,
        entity_type=EnergyEntity.DEVICE_COMMAND_BATCH.value,
        correlation_id=correlation_id,
        rest_payload=rest_payload,
        kafka_payload=kafka_payload,
    )


def build_hes_cancel_wire_request(
    *,
    batch_id: str,
    command: DeviceCommand,
    reason: str,
    correlation_id: str,
) -> HesWireCommandCancelRequest:
    """Build domain-agnostic REST & Kafka HES cancel wire payloads from a DeviceCommand."""
    hes_vendor = (command.hes_vendor or "").strip().lower()
    hes_cmd_id = (command.hes_command_id or command.id).strip()
    rest_payload: JsonDict = {
        "command_id": command.id,
        "hes_command_id": hes_cmd_id,
        "batch_id": batch_id,
        "meter_serial": command.meter_serial,
        "reason": reason,
        "correlation_id": correlation_id,
    }
    kafka_payload: JsonDict = {
        "event_type": _HES_COMMAND_CANCEL_EVENT_TYPE,
        **rest_payload,
    }
    return HesWireCommandCancelRequest(
        batch_id=batch_id,
        command_id=command.id,
        hes_command_id=hes_cmd_id,
        meter_serial=command.meter_serial,
        hes_vendor=hes_vendor,
        hes_connection_id=command.hes_connection_id,
        entity_type=EnergyEntity.DEVICE_COMMAND_BATCH.value,
        correlation_id=correlation_id,
        rest_payload=rest_payload,
        kafka_payload=kafka_payload,
    )


def classify_hes_wire_dispatch_outcome(
    outcome: HesWireCommandDispatchOutcome,
) -> tuple[
    HesDispatchMode,
    tuple[DeviceCommandStatus, DisconnectReasonCode, str] | None,
]:
    """Classify a raw Root-2 HES wire dispatch outcome into Sync Terminal vs Async Accepted."""
    if outcome.hes_transport is ConnectionProtocol.KAFKA:
        return HesDispatchMode.ASYNC_ACCEPTED, None
    payload = outcome.response_payload_json or {}
    raw_mode = str(payload.get("dispatch_mode") or "").strip().upper()
    if outcome.http_status_code == 202 or raw_mode == HesDispatchMode.ASYNC_ACCEPTED.value:
        return HesDispatchMode.ASYNC_ACCEPTED, None
    raw_status = str(payload.get("status") or "")
    raw_reason = str(payload.get("reason_code") or payload.get("error_code") or "")
    detail = str(
        payload.get("detail") or payload.get("message") or payload.get("outcome_detail") or ""
    )
    terminal = classify_hes_terminal_outcome(
        raw_status=raw_status,
        raw_reason=raw_reason,
        detail=detail,
        default_success_detail="HES confirmed synchronous meter disconnect.",
        missing_status_detail=(
            "HES synchronous response omitted required 'status' field (fail-closed)."
        ),
        failure_prefix="HES returned synchronous failure status",
    )
    return HesDispatchMode.SYNC_TERMINAL, terminal


__all__ = [
    "build_hes_cancel_wire_request",
    "build_hes_dispatch_wire_request",
    "classify_hes_wire_dispatch_outcome",
]
