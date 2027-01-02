"""Pure Energy DeviceCommandBatch -> size-bounded MDM result JSON payload mapper."""

from __future__ import annotations

from dataclasses import dataclass

from energy.domain.models import DeviceCommand, DeviceCommandBatch
from seedwork import JsonDict, JsonValue, canonical_json_bytes

MDM_RESULT_MAX_BYTES = 750_000


@dataclass(frozen=True)
class SerializedMdmPayloadPart:
    """Pure size-bounded JSON payload part produced by the MDM result mapper."""

    payload_dict: JsonDict
    payload_bytes: bytes
    record_count: int


def serialize_command_for_mdm(cmd: DeviceCommand) -> JsonDict:
    """Serialize a canonical DeviceCommand for MDM result payloads."""
    return {
        "command_id": cmd.id,
        "external_command_id": cmd.external_command_id,
        "meter_serial": cmd.meter_serial,
        "service_point_code": cmd.service_point_code,
        "account_number": cmd.account_number,
        "hes_vendor": cmd.hes_vendor,
        "hes_command_id": cmd.hes_command_id,
        "status": cmd.status.value,
        "outcome_reason_code": (
            cmd.outcome_reason_code.value if cmd.outcome_reason_code is not None else None
        ),
        "outcome_detail": cmd.outcome_detail,
        "dispatched_at_utc": (
            cmd.dispatched_at_utc.isoformat() if cmd.dispatched_at_utc is not None else None
        ),
        "completed_at_utc": (
            cmd.completed_at_utc.isoformat() if cmd.completed_at_utc is not None else None
        ),
    }


def build_mdm_result_parts(
    *,
    batch: DeviceCommandBatch,
    commands: tuple[DeviceCommand, ...],
    event_kind: str,
    correlation_id: str,
) -> tuple[SerializedMdmPayloadPart, ...]:
    """Build size-bounded JSON payload parts for MDM result delivery."""
    serialized_cmds: list[JsonValue] = [serialize_command_for_mdm(c) for c in commands]
    base_envelope: JsonDict = {
        "event_kind": event_kind,
        "batch_id": batch.id,
        "external_batch_id": batch.external_batch_id,
        "source_system": batch.source_system,
        "command_type": batch.command_type.value,
        "response_mode": batch.response_mode.value,
        "status": batch.status.value,
        "total_count": batch.total_count,
        "succeeded_count": batch.succeeded_count,
        "failed_count": batch.failed_count,
        "skipped_count": batch.skipped_count,
        "blocked_count": batch.blocked_count,
        "expired_count": batch.expired_count,
        "cancelled_count": batch.cancelled_count,
        "correlation_id": correlation_id,
    }
    full_dict: JsonDict = {**base_envelope, "commands": serialized_cmds}
    full_bytes = canonical_json_bytes(full_dict)
    if len(full_bytes) <= MDM_RESULT_MAX_BYTES or len(serialized_cmds) <= 1:
        return (
            SerializedMdmPayloadPart(
                payload_dict=full_dict,
                payload_bytes=full_bytes,
                record_count=max(1, len(serialized_cmds)),
            ),
        )

    chunks: list[list[JsonValue]] = []
    current: list[JsonValue] = []
    base_overhead = len(canonical_json_bytes({**base_envelope, "commands": []})) + 64
    current_size = base_overhead
    for item in serialized_cmds:
        item_size = len(canonical_json_bytes(item)) + 1
        if current and current_size + item_size > MDM_RESULT_MAX_BYTES:
            chunks.append(current)
            current = [item]
            current_size = base_overhead + item_size
        else:
            current.append(item)
            current_size += item_size
    if current:
        chunks.append(current)

    total_parts = len(chunks)
    parts: list[SerializedMdmPayloadPart] = []
    for idx, chunk_cmds in enumerate(chunks, start=1):
        part_dict: JsonDict = {
            **base_envelope,
            "part_index": idx,
            "part_count": total_parts,
            "commands": chunk_cmds,
        }
        parts.append(
            SerializedMdmPayloadPart(
                payload_dict=part_dict,
                payload_bytes=canonical_json_bytes(part_dict),
                record_count=len(chunk_cmds),
            )
        )
    return tuple(parts)


__all__ = [
    "MDM_RESULT_MAX_BYTES",
    "SerializedMdmPayloadPart",
    "build_mdm_result_parts",
    "serialize_command_for_mdm",
]
