"""Pure UTC timestamp, SHA-256, and HTTP status validation helpers (zero external deps)."""

from __future__ import annotations

import re
from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from enum import StrEnum

from seedwork.errors import DomainError, ValidationError
from seedwork.result import Result
from seedwork.types import JsonValue

_SHA256_RE = re.compile(r"[0-9a-f]{64}")


def utc_now() -> datetime:
    """Return current timezone-aware UTC timestamp."""
    return datetime.now(UTC)


def require_aware_now(clock: Callable[[], datetime]) -> Result[datetime, DomainError]:
    """Validate that a clock callback returned a timezone-aware UTC timestamp."""
    return normalize_optional_utc(clock(), field_name="clock")


def is_valid_sha256(value: str) -> bool:
    """Return True when ``value`` is a 64-character lowercase hex SHA-256 digest."""
    return len(value) == 64 and _SHA256_RE.fullmatch(value) is not None


def require_aware_utc(ts: datetime, field_name: str) -> DomainError | None:
    """Return a NAIVE_TIMESTAMP ValidationError if ``ts`` lacks timezone info."""
    if ts.tzinfo is None or ts.utcoffset() is None:
        return ValidationError(
            code="NAIVE_TIMESTAMP",
            message=f"{field_name} must be timezone-aware UTC.",
            remediation_hint="Attach explicit UTC tzinfo before constructing domain records.",
        )
    return None


def normalize_optional_utc(
    ts: datetime | None,
    *,
    field_name: str,
    default_now: datetime | None = None,
) -> Result[datetime, DomainError]:
    """Validate an optional datetime as tz-aware UTC without coercing naive host time."""
    if ts is None:
        if default_now is None:
            return Result.ok(datetime.now(UTC))
        if default_now.tzinfo is None or default_now.utcoffset() is None:
            return Result.fail(
                ValidationError(
                    code="NAIVE_TIMESTAMP",
                    message=f"{field_name} default timestamp must be timezone-aware UTC.",
                    remediation_hint="Attach explicit UTC timezone info on default timestamps.",
                )
            )
        return Result.ok(default_now.astimezone(UTC))
    if ts.tzinfo is None or ts.utcoffset() is None:
        return Result.fail(
            ValidationError(
                code="NAIVE_TIMESTAMP",
                message=f"{field_name} must be timezone-aware UTC.",
                remediation_hint="Attach explicit UTC timezone info on domain timestamps.",
            )
        )
    return Result.ok(ts.astimezone(UTC))


def validate_http_status_code(http_status_code: int | None) -> DomainError | None:
    """Return INVALID_HTTP_STATUS_CODE ValidationError if status code is outside 100..599."""
    if http_status_code is None:
        return None
    if isinstance(http_status_code, bool) or http_status_code < 100 or http_status_code > 599:
        return ValidationError(
            code="INVALID_HTTP_STATUS_CODE",
            message=f"http_status_code must be between 100 and 599 (got {http_status_code!r}).",
            remediation_hint="Record a valid RFC 9110 HTTP status code or leave None.",
        )
    return None


def optional_non_empty_str(value: JsonValue) -> str | None:
    """Return stripped non-empty string if ``value`` is a non-blank str, else None."""
    if isinstance(value, str):
        cleaned = value.strip()
        return cleaned if cleaned else None
    return None


def parse_optional_iso_utc(value: JsonValue) -> datetime | None:
    """Parse an optional ISO-8601 timestamp string into timezone-aware UTC (None on blank/invalid)."""
    raw = optional_non_empty_str(value)
    if raw is None:
        return None
    normalized = f"{raw[:-1]}+00:00" if raw.endswith("Z") else raw
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def parse_aware_iso_utc(
    value: JsonValue,
    *,
    field_name: str,
    invalid_code: str = "INVALID_TIMESTAMP",
    naive_code: str = "NAIVE_TIMESTAMP",
) -> Result[datetime, DomainError]:
    """Parse a required timezone-aware ISO-8601 timestamp string into UTC."""
    raw = optional_non_empty_str(value)
    if raw is None:
        return Result.fail(
            ValidationError(
                code=invalid_code,
                message=f"{field_name} is not a valid ISO-8601 timestamp: '{value}'.",
                remediation_hint=f"Provide a timezone-aware ISO-8601 UTC timestamp for {field_name}.",
            )
        )
    normalized = f"{raw[:-1]}+00:00" if raw.endswith("Z") else raw
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return Result.fail(
            ValidationError(
                code=invalid_code,
                message=f"{field_name} is not a valid ISO-8601 timestamp: '{raw}'.",
                remediation_hint=f"Provide a timezone-aware ISO-8601 UTC timestamp for {field_name}.",
            )
        )
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return Result.fail(
            ValidationError(
                code=naive_code,
                message=f"{field_name} must be timezone-aware UTC.",
                remediation_hint=f"Include explicit timezone offset (e.g. 'Z' or '+00:00') for {field_name}.",
            )
        )
    return Result.ok(parsed.astimezone(UTC))


def parse_optional_enum[EnumT: StrEnum](raw: JsonValue, enum_cls: type[EnumT]) -> EnumT | None:
    """Parse an optional case-insensitive StrEnum value, returning None when blank or invalid."""
    clean = optional_non_empty_str(raw)
    if clean is None:
        return None
    try:
        return enum_cls(clean.upper())
    except ValueError:
        return None


def parse_enum[EnumT: StrEnum](raw: JsonValue, enum_cls: type[EnumT], default: EnumT) -> EnumT:
    """Parse a case-insensitive StrEnum value, falling back to ``default`` when blank or invalid."""
    parsed = parse_optional_enum(raw, enum_cls)
    return parsed if parsed is not None else default


def parse_optional_decimal(
    raw: JsonValue,
    *,
    field_name: str,
    error_code: str = "INVALID_DECIMAL",
    remediation_hint: str | None = None,
) -> Result[Decimal | None, DomainError]:
    """Parse an optional numeric JSON value into Decimal, rejecting booleans and invalid strings."""
    if raw is None or raw == "":
        return Result.ok(None)
    if isinstance(raw, bool) or not isinstance(raw, (int, float, str)):
        return Result.fail(
            ValidationError(
                code=error_code,
                message=f"{field_name} must be numeric.",
                remediation_hint=remediation_hint
                or f"Provide a valid decimal value for {field_name}.",
            )
        )
    try:
        return Result.ok(Decimal(str(raw)))
    except InvalidOperation:
        return Result.fail(
            ValidationError(
                code=error_code,
                message=f"{field_name} is not a valid decimal.",
                remediation_hint=remediation_hint
                or f"Provide a valid decimal value for {field_name}.",
            )
        )


def reject_non_standard_json_constant(token: str) -> object:
    """``json.loads(parse_constant=...)`` callback forbidding NaN/Infinity tokens."""
    raise ValueError(f"Non-standard JSON numeric constant '{token}' is forbidden")
