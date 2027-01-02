"""Pure Energy DeviceCommand <-> HES wire JSON payload & outcome mapper (zero connectors)."""

from __future__ import annotations

from datetime import UTC, datetime

from connections import ConnectionProtocol
from energy.domain.models import (
    DeviceCommand,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectReasonCode,
    HesDispatchMode,
)
from energy.domain.rules import classify_hes_terminal_outcome
from seedwork import JsonDict

HES_COMMAND_REQUESTED_EVENT_TYPE = "hes.device_command.requested"
HES_COMMAND_CANCEL_EVENT_TYPE = "hes.device_command.cancel"


def build_hes_dispatch_payloads(
    *,
    batch_id: str,
    command: DeviceCommand,
    hes_vendor: str,
    hes_device_id: str,
    command_type: DeviceCommandType,
    correlation_id: str,
    expires_at_utc: datetime,
) -> tuple[JsonDict, JsonDict]:
    """Build pure REST & Kafka HES dispatch JSON payloads from a canonical DeviceCommand."""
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
        "event_type": HES_COMMAND_REQUESTED_EVENT_TYPE,
        **rest_payload,
        "hes_vendor": clean_vendor,
    }
    return rest_payload, kafka_payload


def build_hes_cancel_payloads(
    *,
    batch_id: str,
    command: DeviceCommand,
    reason: str,
    correlation_id: str,
) -> tuple[JsonDict, JsonDict]:
    """Build pure REST & Kafka HES cancel JSON payloads from a canonical DeviceCommand."""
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
        "event_type": HES_COMMAND_CANCEL_EVENT_TYPE,
        **rest_payload,
    }
    return rest_payload, kafka_payload


def classify_hes_wire_dispatch_outcome(
    *,
    hes_transport: ConnectionProtocol,
    http_status_code: int | None,
    response_payload_json: JsonDict | None,
) -> tuple[
    HesDispatchMode,
    tuple[DeviceCommandStatus, DisconnectReasonCode, str] | None,
]:
    """Classify a raw HES dispatch wire outcome into Sync Terminal vs Async Accepted."""
    if hes_transport is ConnectionProtocol.KAFKA:
        return HesDispatchMode.ASYNC_ACCEPTED, None
    payload = response_payload_json or {}
    raw_mode = str(payload.get("dispatch_mode") or "").strip().upper()
    if http_status_code == 202 or raw_mode == HesDispatchMode.ASYNC_ACCEPTED.value:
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
    "HES_COMMAND_CANCEL_EVENT_TYPE",
    "HES_COMMAND_REQUESTED_EVENT_TYPE",
    "build_hes_cancel_payloads",
    "build_hes_dispatch_payloads",
    "classify_hes_wire_dispatch_outcome",
]
