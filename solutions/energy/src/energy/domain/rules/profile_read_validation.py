"""Pure synchronous request validation & canonical SHA-256 fingerprinting for HES Profile Reads."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from energy.domain.models.profile_read import (
    ProfileReadDeviceTarget,
    ProfileReadPolicyConfig,
)
from energy.domain.models.profile_read_enums import (
    PROFILE_READ_CATALOG,
    PROFILE_READ_EXPECTED_TYPE,
    ProfileCatalogEntry,
    ProfileCommandDestination,
    ProfileReadName,
    ProfileReadPriority,
    ProfileReadValidationErrorCode,
)
from energy.domain.rules._profile_read_parsers import (
    parse_device_targets,
    parse_retry_config,
    parse_window_range,
    require_non_empty_str,
)
from energy.domain.rules.profile_read_rules import parse_local_wire_timestamp
from seedwork import DomainError, JsonDict, Result, ValidationError, canonical_json_sha256


@dataclass(frozen=True)
class NormalizedProfileReadRequest:
    """Validated, canonicalized inbound bulk profile read request ready for atomic persistence."""

    request_id: str
    request_timestamp_utc: datetime
    source_system: str
    key_reference: str | None
    catalog_entry: ProfileCatalogEntry
    priority: ProfileReadPriority
    retry_interval_seconds: int
    retry_count_limit: int | None
    expiry_at_utc: datetime | None
    start_date_utc: datetime | None
    end_date_utc: datetime | None
    devices: tuple[ProfileReadDeviceTarget, ...]
    fingerprint_sha256: str


def validate_and_normalize_bulk_profile_request(
    body: JsonDict,
    *,
    policy: ProfileReadPolicyConfig,
) -> Result[NormalizedProfileReadRequest, DomainError]:
    """Validate an inbound MDMS bulk profile read JSON body against all 8 catalog rules."""
    req_id_res = require_non_empty_str(body, "requestId")
    if req_id_res.is_err:
        return Result.fail(req_id_res.unwrap_err())
    src_res = require_non_empty_str(body, "sourceSystem")
    if src_res.is_err:
        return Result.fail(src_res.unwrap_err())
    req_ts_res = parse_local_wire_timestamp(
        body.get("requestTimestamp"),
        field_name="requestTimestamp",
        iana_timezone=policy.iana_timezone,
    )
    if req_ts_res.is_err:
        return Result.fail(req_ts_res.unwrap_err())

    raw_type = body.get("profileType")
    if not isinstance(raw_type, str) or raw_type.strip() != PROFILE_READ_EXPECTED_TYPE:
        return Result.fail(
            ValidationError(
                code=ProfileReadValidationErrorCode.INVALID_PROFILE_TYPE.value,
                message=f"profileType must be '{PROFILE_READ_EXPECTED_TYPE}'.",
                remediation_hint=f"Set profileType to '{PROFILE_READ_EXPECTED_TYPE}'.",
            )
        )

    raw_name = body.get("profileName")
    try:
        profile_name = ProfileReadName(raw_name.strip() if isinstance(raw_name, str) else "")
    except ValueError:
        return Result.fail(
            ValidationError(
                code=ProfileReadValidationErrorCode.INVALID_PROFILE_NAME.value,
                message=f"Unsupported profileName '{raw_name}'.",
                remediation_hint="Use INSTANTANEOUS_PROFILE, DAILY_LOAD_PROFILE, DELTA_LOAD_PROFILE, or BILLING_PROFILE.",
            )
        )

    raw_dest = body.get("commandTo")
    try:
        destination = ProfileCommandDestination(
            raw_dest.strip() if isinstance(raw_dest, str) else ""
        )
    except ValueError:
        return Result.fail(
            ValidationError(
                code=ProfileReadValidationErrorCode.INVALID_COMMAND_DESTINATION.value,
                message=f"Unsupported commandTo '{raw_dest}'.",
                remediation_hint="Set commandTo to 'HESDB' or 'Meter'.",
            )
        )
    catalog_entry = PROFILE_READ_CATALOG[(profile_name, destination)]

    raw_prio = body.get("priority")
    if raw_prio is None:
        priority = ProfileReadPriority.NORMAL
    else:
        try:
            priority = ProfileReadPriority(
                raw_prio.strip().upper() if isinstance(raw_prio, str) else ""
            )
        except ValueError:
            return Result.fail(
                ValidationError(
                    code=ProfileReadValidationErrorCode.INVALID_PRIORITY.value,
                    message=f"Unsupported priority '{raw_prio}'.",
                    remediation_hint="Use LOW, NORMAL, HIGH, or CRITICAL.",
                )
            )

    win_res = parse_window_range(body, entry=catalog_entry, iana_timezone=policy.iana_timezone)
    if win_res.is_err:
        return Result.fail(win_res.unwrap_err())
    start_utc, end_utc = win_res.unwrap()

    expiry_utc: datetime | None = None
    if "expiryTimestamp" in body and body["expiryTimestamp"] is not None:
        exp_res = parse_local_wire_timestamp(
            body["expiryTimestamp"],
            field_name="expiryTimestamp",
            iana_timezone=policy.iana_timezone,
        )
        if exp_res.is_err:
            return Result.fail(exp_res.unwrap_err())
        expiry_utc = exp_res.unwrap()

    retry_res = parse_retry_config(body, policy)
    if retry_res.is_err:
        return Result.fail(retry_res.unwrap_err())
    retry_interval_seconds, retry_count_limit = retry_res.unwrap()

    dev_res = parse_device_targets(body, policy)
    if dev_res.is_err:
        return Result.fail(dev_res.unwrap_err())
    devices = dev_res.unwrap()

    raw_key_ref = body.get("keyReference")
    key_ref = raw_key_ref.strip() if isinstance(raw_key_ref, str) and raw_key_ref.strip() else None

    canonical_payload: JsonDict = {
        "sourceSystem": src_res.unwrap(),
        "requestId": req_id_res.unwrap(),
        "keyReference": key_ref,
        "profileName": catalog_entry.profile_name.value,
        "commandTo": catalog_entry.destination.value,
        "priority": priority.value,
        "startDateUtc": start_utc.isoformat() if start_utc is not None else None,
        "endDateUtc": end_utc.isoformat() if end_utc is not None else None,
        "expiryAtUtc": expiry_utc.isoformat() if expiry_utc is not None else None,
        "retryIntervalSeconds": retry_interval_seconds,
        "retryCountLimit": retry_count_limit,
        "devices": [{"deviceId": d.device_id, "trackingId": d.tracking_id} for d in devices],
    }
    return Result.ok(
        NormalizedProfileReadRequest(
            request_id=req_id_res.unwrap(),
            request_timestamp_utc=req_ts_res.unwrap(),
            source_system=src_res.unwrap(),
            key_reference=key_ref,
            catalog_entry=catalog_entry,
            priority=priority,
            retry_interval_seconds=retry_interval_seconds,
            retry_count_limit=retry_count_limit,
            expiry_at_utc=expiry_utc,
            start_date_utc=start_utc,
            end_date_utc=end_utc,
            devices=devices,
            fingerprint_sha256=canonical_json_sha256(canonical_payload),
        )
    )


__all__ = [
    "NormalizedProfileReadRequest",
    "validate_and_normalize_bulk_profile_request",
]
