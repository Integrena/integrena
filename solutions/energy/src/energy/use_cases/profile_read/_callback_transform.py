"""Shared pure OBIS callback normalization & MDMS UTF-8 JSON serializer (Webhook + Kafka + Replay)."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime

from correlation import WorkflowLinkStatus
from energy.domain.models import (
    PROFILE_COMMAND_STATUS_TOPIC,
    PROFILE_READ_CATALOG,
    CanonicalProfileCapture,
    ProfileReadBatch,
    ProfileReadCommand,
    ProfileReadCommandStatus,
    ProfileReadErrorCode,
    ProfileReadPolicyConfig,
)
from energy.mappers.mdms_profile_kafka.serializer import (
    serialize_profile_outcome_message,
    serialize_profile_status_message,
)
from energy.use_cases.profile_read._callback_loader import ParsedProfileCallback
from energy.use_cases.profile_read.ports import HesProfileCallbackMapperPort
from security import scrub_string_value
from seedwork import JsonDict


@dataclass(frozen=True, slots=True)
class TransformedProfileCallback:
    """Normalized OBIS outcome + exact MDMS Kafka bytes ready for single or batch publish."""

    command_status: ProfileReadCommandStatus
    link_status: WorkflowLinkStatus
    captures: tuple[CanonicalProfileCapture, ...]
    outcome_topic: str
    outcome_bytes: bytes
    outcome_audit_json: JsonDict
    status_topic: str | None
    status_bytes: bytes | None
    status_audit_json: JsonDict | None
    error_code: str | None
    error_message: str | None


def transform_profile_callback_to_mdms(
    *,
    parsed: ParsedProfileCallback,
    vendor: str,
    batch: ProfileReadBatch,
    command: ProfileReadCommand,
    iana_timezone: str,
    policy: ProfileReadPolicyConfig,
    sentinel_canonical_codes: frozenset[str],
    callback_mappers: Mapping[str, HesProfileCallbackMapperPort],
    now_utc: datetime,
) -> TransformedProfileCallback:
    """Map raw vendor callback envelopes to canonical OBIS captures and serialize MDMS wire JSON."""
    captures: tuple[CanonicalProfileCapture, ...] = ()
    err_code: str | None = None
    err_msg: str | None = None

    if parsed.error_message is not None:
        cmd_status = ProfileReadCommandStatus.FAILED
        err_code = ProfileReadErrorCode.COMMUNICATION_FAILURE.value
        err_msg = parsed.error_message
        link_status = WorkflowLinkStatus.FAILED
    else:
        mapper = callback_mappers.get(vendor)
        if mapper is None:
            cmd_status = ProfileReadCommandStatus.FAILED
            err_code = ProfileReadErrorCode.PROFILE_NOT_SUPPORTED.value
            err_msg = f"No async callback mapper registered for HES vendor '{vendor}'."
            link_status = WorkflowLinkStatus.FAILED
        else:
            mapped_res = mapper.map_callback_envelopes(
                parsed.envelopes,
                start_utc=batch.start_date_utc,
                end_utc=batch.end_date_utc,
                sentinel_canonical_codes=sentinel_canonical_codes,
                include_vendor_diagnostic_registers=policy.include_vendor_diagnostic_registers,
            )
            if mapped_res.is_err:
                cmd_status = ProfileReadCommandStatus.FAILED
                err_code = ProfileReadErrorCode.INTERNAL_ERROR.value
                err_msg = mapped_res.unwrap_err().message
                link_status = WorkflowLinkStatus.FAILED
            else:
                captures = mapped_res.unwrap()
                cmd_status = (
                    ProfileReadCommandStatus.SUCCESS
                    if captures
                    else ProfileReadCommandStatus.NO_DATA
                )
                link_status = WorkflowLinkStatus.COMPLETED

    safe_err_msg = scrub_string_value(err_msg) if err_msg is not None else None
    catalog_entry = PROFILE_READ_CATALOG[(batch.profile_name, batch.command_to)]
    serialized = serialize_profile_outcome_message(
        topic=catalog_entry.kafka_topic,
        request_id=batch.request_id,
        tracking_id=command.tracking_id,
        device_id=command.device_id,
        profile_name=batch.profile_name,
        profile_obis_dotted=catalog_entry.profile_obis_dotted,
        response_from=batch.command_to,
        status=cmd_status,
        hes_datetime_utc=now_utc,
        iana_timezone=iana_timezone,
        captures=captures,
        error_code=err_code,
        error_message=safe_err_msg,
    )

    status_topic: str | None = None
    status_bytes: bytes | None = None
    status_json: JsonDict | None = None
    if policy.publish_status_topic:
        status_topic = PROFILE_COMMAND_STATUS_TOPIC
        status_bytes, status_json = serialize_profile_status_message(
            request_id=batch.request_id,
            tracking_id=command.tracking_id,
            device_id=command.device_id,
            profile_name=batch.profile_name,
            profile_obis_dotted=catalog_entry.profile_obis_dotted,
            response_from=batch.command_to,
            status=cmd_status,
            attempts_used=command.attempts_used,
            records_published=serialized.capture_count,
            completed_at_utc=now_utc,
            iana_timezone=iana_timezone,
            error_code=err_code,
            error_message=safe_err_msg,
        )

    return TransformedProfileCallback(
        command_status=cmd_status,
        link_status=link_status,
        captures=captures,
        outcome_topic=catalog_entry.kafka_topic,
        outcome_bytes=serialized.payload_bytes,
        outcome_audit_json=serialized.audit_payload_json,
        status_topic=status_topic,
        status_bytes=status_bytes,
        status_audit_json=status_json,
        error_code=err_code,
        error_message=safe_err_msg,
    )


__all__ = ["TransformedProfileCallback", "transform_profile_callback_to_mdms"]
