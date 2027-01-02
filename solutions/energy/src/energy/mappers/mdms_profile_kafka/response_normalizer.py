"""Pure inbound HES profile field extraction and OBIS-to-MDMS wire normalization (zero I/O)."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime

from correlation import WorkflowLinkStatus
from energy.domain.models import (
    PROFILE_COMMAND_STATUS_TOPIC,
    PROFILE_READ_CATALOG,
    CanonicalProfileCapture,
    HesProfilePayloadMapperPort,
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
from security import scrub_string_value
from seedwork import JsonDict

_JOB_ID_KEYS: tuple[str, ...] = ("hesJobId", "jobId", "correlationId")
_ENVELOPE_KEYS: tuple[str, ...] = ("envelopes", "data", "profiles")


@dataclass(frozen=True, slots=True)
class ExtractedProfilePayload:
    """Extracted correlation & vendor envelope fields from any inbound HES profile payload."""

    hes_job_id: str | None
    vendor: str
    envelopes: tuple[JsonDict, ...]
    error_message: str | None


@dataclass(frozen=True, slots=True)
class NormalizedProfileResponse:
    """Normalized OBIS captures + exact MDMS Kafka payload bytes ready for batch publish."""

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


def _extract_job_and_vendor(
    payload: JsonDict, *, default_source_system: str
) -> tuple[str | None, str]:
    """Extract normalized ``(hes_job_id, vendor)`` without scanning profile envelopes."""
    hes_job_id: str | None = None
    for key in _JOB_ID_KEYS:
        val = payload.get(key)
        if isinstance(val, str):
            stripped = val.strip()
            if stripped:
                hes_job_id = stripped
                break
    raw_vendor = payload.get("vendor")
    if isinstance(raw_vendor, str):
        cleaned_vendor = raw_vendor.strip()
        vendor = cleaned_vendor.lower() if cleaned_vendor else default_source_system.strip().lower()
    else:
        vendor = default_source_system.strip().lower()
    return hes_job_id, vendor


def extract_profile_correlation_pair(
    payload: JsonDict, *, default_source_system: str
) -> tuple[str, str] | None:
    """Return ``(vendor, hes_job_id)`` without scanning or copying profile envelopes."""
    hes_job_id, vendor = _extract_job_and_vendor(
        payload, default_source_system=default_source_system
    )
    return (vendor, hes_job_id) if vendor and hes_job_id else None


def extract_profile_payload_fields(
    payload: JsonDict, *, default_source_system: str
) -> ExtractedProfilePayload:
    """Extract vendor, job ID, error, and envelopes from any inbound HES profile JSON payload."""
    hes_job_id, vendor = _extract_job_and_vendor(
        payload, default_source_system=default_source_system
    )
    raw_err = payload.get("errorMessage") or payload.get("error")
    err_msg = raw_err.strip() if isinstance(raw_err, str) and raw_err.strip() else None
    envelopes: list[JsonDict] = []
    for key in _ENVELOPE_KEYS:
        raw_list = payload.get(key)
        if isinstance(raw_list, list):
            for item in raw_list:
                if isinstance(item, dict):
                    envelopes.append(item)
            break
    return ExtractedProfilePayload(
        hes_job_id=hes_job_id,
        vendor=vendor,
        envelopes=tuple(envelopes),
        error_message=err_msg,
    )


def normalize_profile_response_to_mdms(
    *,
    parsed: ExtractedProfilePayload,
    batch: ProfileReadBatch,
    command: ProfileReadCommand,
    iana_timezone: str,
    policy: ProfileReadPolicyConfig,
    sentinel_canonical_codes: frozenset[str],
    payload_mappers: Mapping[str, HesProfilePayloadMapperPort],
    now_utc: datetime,
) -> NormalizedProfileResponse:
    """Normalize raw HES envelopes via OCP vendor mapper and serialize MDMS wire JSON."""
    captures: tuple[CanonicalProfileCapture, ...] = ()
    err_code: str | None = None
    err_msg: str | None = None

    if parsed.error_message is not None:
        cmd_status = ProfileReadCommandStatus.FAILED
        err_code = ProfileReadErrorCode.COMMUNICATION_FAILURE.value
        err_msg = parsed.error_message
        link_status = WorkflowLinkStatus.FAILED
    else:
        mapper = payload_mappers.get(parsed.vendor)
        if mapper is None:
            cmd_status = ProfileReadCommandStatus.FAILED
            err_code = ProfileReadErrorCode.PROFILE_NOT_SUPPORTED.value
            err_msg = f"No profile payload mapper registered for HES vendor '{parsed.vendor}'."
            link_status = WorkflowLinkStatus.FAILED
        else:
            mapped_res = mapper.map_envelopes(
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

    safe_err = scrub_string_value(err_msg) if err_msg is not None else None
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
        error_message=safe_err,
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
            error_message=safe_err,
        )
    return NormalizedProfileResponse(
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
        error_message=safe_err,
    )


__all__ = [
    "ExtractedProfilePayload",
    "NormalizedProfileResponse",
    "extract_profile_correlation_pair",
    "extract_profile_payload_fields",
    "normalize_profile_response_to_mdms",
]
