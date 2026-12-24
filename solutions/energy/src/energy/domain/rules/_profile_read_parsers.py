"""Field-level parsers for inbound HES On-Demand Profile Read bulk requests."""

from __future__ import annotations

import re
from datetime import datetime

from energy.domain.models.profile_read import (
    ProfileReadDeviceTarget,
    ProfileReadPolicyConfig,
)
from energy.domain.models.profile_read_enums import (
    ProfileCatalogEntry,
    ProfileReadValidationErrorCode,
    ProfileWindowRequirement,
    RetryIntervalUnit,
)
from energy.domain.rules.profile_read_rules import parse_local_wire_timestamp
from seedwork import DomainError, JsonDict, PayloadTooLargeError, Result, ValidationError

_WHOLE_NUMBER_RE = re.compile(r"^[0-9]+$")


def require_non_empty_str(body: JsonDict, key: str) -> Result[str, DomainError]:
    val = body.get(key)
    if not isinstance(val, str) or not val.strip():
        return Result.fail(
            ValidationError(
                code=ProfileReadValidationErrorCode.INVALID_REQUEST_BODY.value,
                message=f"Field '{key}' is required and must be a non-empty string.",
                remediation_hint=f"Provide a non-empty string value for '{key}'.",
            )
        )
    return Result.ok(val.strip())


def parse_retry_config(
    body: JsonDict,
    policy: ProfileReadPolicyConfig,
) -> Result[tuple[int, int | None], DomainError]:
    raw_unit = body.get("retryIntervalconfig")
    if raw_unit is None:
        unit = RetryIntervalUnit.MINS
    elif isinstance(raw_unit, str):
        try:
            unit = RetryIntervalUnit(raw_unit.strip().lower())
        except ValueError:
            return Result.fail(
                ValidationError(
                    code=ProfileReadValidationErrorCode.INVALID_RETRY_CONFIG.value,
                    message=f"Unsupported retryIntervalconfig '{raw_unit}'.",
                    remediation_hint="Use one of: secs, mins, hours.",
                )
            )
    else:
        return Result.fail(
            ValidationError(
                code=ProfileReadValidationErrorCode.INVALID_RETRY_CONFIG.value,
                message="retryIntervalconfig must be 'secs', 'mins', or 'hours'.",
                remediation_hint="Provide a valid retryIntervalconfig string.",
            )
        )

    raw_interval = body.get("retryInterval")
    if raw_interval is None:
        interval_val = policy.default_retry_interval_mins
        unit = RetryIntervalUnit.MINS
    elif isinstance(raw_interval, bool) or not isinstance(raw_interval, int) or raw_interval <= 0:
        return Result.fail(
            ValidationError(
                code=ProfileReadValidationErrorCode.INVALID_RETRY_CONFIG.value,
                message="retryInterval must be a positive integer.",
                remediation_hint="Provide a positive integer retryInterval or omit it.",
            )
        )
    else:
        interval_val = raw_interval

    retry_count_limit: int | None = None
    if "retryCount" in body:
        raw_count = body["retryCount"]
        if not isinstance(raw_count, str) or not _WHOLE_NUMBER_RE.fullmatch(raw_count.strip()):
            return Result.fail(
                ValidationError(
                    code=ProfileReadValidationErrorCode.INVALID_RETRY_CONFIG.value,
                    message="retryCount must be a non-negative whole-number string (e.g. '0', '5').",
                    remediation_hint="Pass a non-negative integer string or omit retryCount.",
                )
            )
        parsed_count = int(raw_count.strip())
        if parsed_count > policy.max_retry_count:
            return Result.fail(
                ValidationError(
                    code=ProfileReadValidationErrorCode.INVALID_RETRY_CONFIG.value,
                    message=f"retryCount ({parsed_count}) exceeds ceiling ({policy.max_retry_count}).",
                    remediation_hint=f"Use retryCount <= {policy.max_retry_count}.",
                )
            )
        retry_count_limit = parsed_count

    return Result.ok((interval_val * unit.multiplier_seconds, retry_count_limit))


def parse_window_range(
    body: JsonDict,
    *,
    entry: ProfileCatalogEntry,
    iana_timezone: str,
) -> Result[tuple[datetime | None, datetime | None], DomainError]:
    has_start = "startDate" in body and body["startDate"] is not None
    has_end = "endDate" in body and body["endDate"] is not None
    if entry.window_requirement is ProfileWindowRequirement.FORBIDDEN:
        if has_start or has_end:
            return Result.fail(
                ValidationError(
                    code=ProfileReadValidationErrorCode.UNEXPECTED_DATE_RANGE.value,
                    message="startDate and endDate must be omitted for live Meter Instant Read.",
                    remediation_hint="Remove startDate and endDate when commandTo=Meter on INSTANTANEOUS_PROFILE.",
                )
            )
        return Result.ok((None, None))

    if not has_start or not has_end:
        return Result.fail(
            ValidationError(
                code=ProfileReadValidationErrorCode.INVALID_DATE_RANGE.value,
                message="Both startDate and endDate are required for this profile and destination.",
                remediation_hint="Supply startDate < endDate in YYYY-MM-DDTHH:mm:ss format.",
            )
        )
    start_res = parse_local_wire_timestamp(
        body["startDate"], field_name="startDate", iana_timezone=iana_timezone
    )
    if start_res.is_err:
        return Result.fail(start_res.unwrap_err())
    end_res = parse_local_wire_timestamp(
        body["endDate"], field_name="endDate", iana_timezone=iana_timezone
    )
    if end_res.is_err:
        return Result.fail(end_res.unwrap_err())
    start_utc, end_utc = start_res.unwrap(), end_res.unwrap()
    if start_utc >= end_utc:
        return Result.fail(
            ValidationError(
                code=ProfileReadValidationErrorCode.INVALID_DATE_RANGE.value,
                message="startDate must be strictly earlier than endDate.",
                remediation_hint="Ensure startDate < endDate for [startDate, endDate).",
            )
        )
    return Result.ok((start_utc, end_utc))


def parse_device_targets(
    body: JsonDict,
    policy: ProfileReadPolicyConfig,
) -> Result[tuple[ProfileReadDeviceTarget, ...], DomainError]:
    raw_devices = body.get("devices")
    if not isinstance(raw_devices, list) or not raw_devices:
        return Result.fail(
            ValidationError(
                code=ProfileReadValidationErrorCode.EMPTY_DEVICES.value,
                message="Field 'devices' must be a non-empty JSON array.",
                remediation_hint="Include at least one {deviceId, trackingId} entry.",
            )
        )
    if len(raw_devices) > policy.max_bulk_devices:
        return Result.fail(
            PayloadTooLargeError(
                code=ProfileReadValidationErrorCode.BULK_LIMIT_EXCEEDED.value,
                message=(
                    f"Bulk request has {len(raw_devices)} devices, exceeding ceiling "
                    f"{policy.max_bulk_devices}."
                ),
                remediation_hint=f"Split into batches of <= {policy.max_bulk_devices} devices.",
            )
        )
    seen: set[str] = set()
    targets: list[ProfileReadDeviceTarget] = []
    for idx, entry in enumerate(raw_devices):
        if not isinstance(entry, dict):
            return Result.fail(
                ValidationError(
                    code=ProfileReadValidationErrorCode.INVALID_REQUEST_BODY.value,
                    message=f"devices[{idx}] must be a JSON object.",
                    remediation_hint="Provide {deviceId, trackingId} objects.",
                )
            )
        dev_id, trk_id = entry.get("deviceId"), entry.get("trackingId")
        if not isinstance(dev_id, str) or not dev_id.strip():
            return Result.fail(
                ValidationError(
                    code=ProfileReadValidationErrorCode.INVALID_REQUEST_BODY.value,
                    message=f"devices[{idx}].deviceId must be a non-empty string.",
                    remediation_hint="Provide a non-empty deviceId.",
                )
            )
        if not isinstance(trk_id, str) or not trk_id.strip():
            return Result.fail(
                ValidationError(
                    code=ProfileReadValidationErrorCode.INVALID_REQUEST_BODY.value,
                    message=f"devices[{idx}].trackingId must be a non-empty string.",
                    remediation_hint="Provide a unique trackingId.",
                )
            )
        clean_trk = trk_id.strip()
        if clean_trk in seen:
            return Result.fail(
                ValidationError(
                    code=ProfileReadValidationErrorCode.DUPLICATE_TRACKING_ID.value,
                    message=f"Duplicate trackingId '{clean_trk}' within the same request.",
                    remediation_hint="Ensure every device entry has a unique trackingId.",
                )
            )
        seen.add(clean_trk)
        targets.append(ProfileReadDeviceTarget(device_id=dev_id.strip(), tracking_id=clean_trk))
    return Result.ok(tuple(targets))
