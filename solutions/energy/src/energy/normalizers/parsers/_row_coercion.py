"""Scalar coercion, dual-channel row emission, and stream input guards for AMI parsers."""

from __future__ import annotations

import math
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from typing import BinaryIO

from energy.entities.models import (
    ProfileType,
    QualityFlag,
    QuarantineReasonCode,
)
from energy.logic.vee.ports.storage import BatchIngestContext
from seedwork import DomainError, ValidationError

DEFAULT_IMPORT_OBIS = "1-0:1.8.0*255"
DEFAULT_EXPORT_OBIS = "1-0:2.8.0*255"
UTF8_BOM = b"\xef\xbb\xbf"
_DEFAULT_PEEK_BYTES = 4096


@dataclass(frozen=True, slots=True)
class RawParsedRow:
    """Intermediate typed row flushed in bounded chunks into a PyArrow RecordBatch.

    ``row_index`` is assigned monotonically in a single place inside ``chunk_rows()``.
    """

    meter_serial: str | None
    service_point_code: str | None
    profile_type: str
    obis_code: str | None
    raw_captured_at: str | None
    raw_measured_at: str | None
    interval_minutes: int | None
    raw_value: str | None
    unit: str | None
    revision: int
    status_word: int
    reading_reason: int | None
    data_source: int | None
    voltage_v: float | None
    vendor_quality_flag: str | None
    raw_byte_offset: int
    raw_byte_length: int
    parse_error_code: str | None = None
    parse_error_detail: str | None = None


def validate_parse_stream_inputs(
    stream: BinaryIO,
    *,
    chunk_size: int,
) -> DomainError | None:
    """Eagerly validate parser inputs before returning a lazy RecordBatch iterator."""
    if chunk_size <= 0:
        return ValidationError(
            code="INVALID_CHUNK_SIZE",
            message=f"chunk_size must be positive, got {chunk_size}.",
            remediation_hint="Provide a positive integer chunk_size (e.g. 50_000).",
        )
    if not stream.seekable():
        return ValidationError(
            code="NON_SEEKABLE_STREAM",
            message="AMI vendor parser requires a seekable BinaryIO stream.",
            remediation_hint="Buffer or spool compressed streams into a seekable TemporaryFile first.",
        )
    return None


def first_present(mapping: Mapping[str, object], *keys: str) -> object | None:
    """Return the first non-None, non-blank value without treating numeric 0 or 0.0 as falsy."""
    for key in keys:
        if key not in mapping:
            continue
        val = mapping[key]
        if val is None:
            continue
        if isinstance(val, str) and not val.strip():
            continue
        return val
    return None


def coerce_optional_str(value: object) -> str | None:
    """Convert non-empty non-bool scalars to stripped str; preserve '0' and '0.0'."""
    if value is None or isinstance(value, bool):
        return None
    text = str(value).strip()
    return text if text else None


def coerce_optional_int(value: object) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    text = str(value).strip()
    if not text:
        return None
    try:
        return int(text)
    except ValueError:
        return None


def coerce_optional_float(value: object) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        parsed = float(value)
        return parsed if math.isfinite(parsed) else None
    text = str(value).strip()
    if not text:
        return None
    try:
        parsed = float(text)
    except ValueError:
        return None
    return parsed if math.isfinite(parsed) else None


def map_vendor_quality(
    raw_quality: object,
    mapping: Mapping[str, QualityFlag],
    *,
    missing_default: QualityFlag = QualityFlag.RAW_UNVALIDATED,
) -> str:
    """Map vendor-specific quality tokens onto canonical QualityFlag values.

    Missing/blank quality fields fall back to ``missing_default``. Any unrecognized non-empty
    token ALWAYS maps to ``RAW_UNVALIDATED`` (never silently promoted to ``VALIDATED``).
    """
    token = coerce_optional_str(raw_quality)
    if token is None:
        return missing_default.value
    upper = token.upper()
    if upper in mapping:
        return mapping[upper].value
    try:
        return QualityFlag(upper).value
    except ValueError:
        return QualityFlag.RAW_UNVALIDATED.value


def resolve_profile_type(raw_profile: object, default: ProfileType) -> str:
    token = coerce_optional_str(raw_profile)
    if token is None:
        return default.value
    try:
        return ProfileType(token.upper()).value
    except ValueError:
        return default.value


def default_interval_minutes_for_profile(
    interval_minutes: int | None,
    profile_type: str,
) -> int | None:
    """Default interval_minutes to 15 only for INTERVAL_LOAD profiles; keep None otherwise."""
    if interval_minutes is not None:
        return interval_minutes
    if profile_type == ProfileType.INTERVAL_LOAD.value:
        return 15
    return None


def make_malformed_row(
    *,
    context: BatchIngestContext,
    byte_offset: int,
    byte_length: int,
    detail: str,
    meter_serial: str | None = None,
    raw_captured_at: str | None = None,
) -> RawParsedRow:
    """Build a uniform Quarantine-and-Continue row for a single malformed source record."""
    return RawParsedRow(
        meter_serial=meter_serial if meter_serial is not None else context.default_meter_serial,
        service_point_code=None,
        profile_type=context.default_profile_type.value,
        obis_code=None,
        raw_captured_at=raw_captured_at,
        raw_measured_at=raw_captured_at,
        interval_minutes=None,
        raw_value=None,
        unit=None,
        revision=0,
        status_word=0,
        reading_reason=None,
        data_source=None,
        voltage_v=None,
        vendor_quality_flag=None,
        raw_byte_offset=byte_offset,
        raw_byte_length=byte_length,
        parse_error_code=QuarantineReasonCode.MALFORMED_RECORD_SCHEMA.value,
        parse_error_detail=detail,
    )


def emit_dual_channel_rows(
    *,
    meter_serial: str | None,
    service_point_code: str | None,
    profile_type: str,
    explicit_obis: str | None,
    raw_captured_at: str | None,
    raw_measured_at: str | None,
    interval_minutes: int | None,
    delivered_raw: str | None,
    received_raw: str | None,
    unit: str,
    revision: int,
    status_word: int,
    voltage_v: float | None,
    quality_flag: str,
    byte_offset: int,
    byte_length: int,
    vendor_label: str,
) -> Iterator[RawParsedRow]:
    """Emit import (1.8.0) and/or export (2.8.0) rows while preserving valid 0.0 readings."""
    emitted_import = False
    if delivered_raw is not None:
        yield RawParsedRow(
            meter_serial=meter_serial,
            service_point_code=service_point_code,
            profile_type=profile_type,
            obis_code=explicit_obis or DEFAULT_IMPORT_OBIS,
            raw_captured_at=raw_captured_at,
            raw_measured_at=raw_measured_at,
            interval_minutes=interval_minutes,
            raw_value=delivered_raw,
            unit=unit,
            revision=revision,
            status_word=status_word,
            reading_reason=None,
            data_source=None,
            voltage_v=voltage_v,
            vendor_quality_flag=quality_flag,
            raw_byte_offset=byte_offset,
            raw_byte_length=byte_length,
        )
        emitted_import = True

    if received_raw is not None:
        yield RawParsedRow(
            meter_serial=meter_serial,
            service_point_code=service_point_code,
            profile_type=profile_type,
            obis_code=DEFAULT_EXPORT_OBIS,
            raw_captured_at=raw_captured_at,
            raw_measured_at=raw_measured_at,
            interval_minutes=interval_minutes,
            raw_value=received_raw,
            unit=unit,
            revision=revision,
            status_word=status_word,
            reading_reason=None,
            data_source=None,
            voltage_v=voltage_v,
            vendor_quality_flag=quality_flag,
            raw_byte_offset=byte_offset,
            raw_byte_length=byte_length,
        )
        return

    if not emitted_import:
        yield RawParsedRow(
            meter_serial=meter_serial,
            service_point_code=service_point_code,
            profile_type=profile_type,
            obis_code=explicit_obis or DEFAULT_IMPORT_OBIS,
            raw_captured_at=raw_captured_at,
            raw_measured_at=raw_measured_at,
            interval_minutes=interval_minutes,
            raw_value=None,
            unit=unit,
            revision=revision,
            status_word=status_word,
            reading_reason=None,
            data_source=None,
            voltage_v=voltage_v,
            vendor_quality_flag=quality_flag,
            raw_byte_offset=byte_offset,
            raw_byte_length=byte_length,
            parse_error_code=QuarantineReasonCode.MALFORMED_RECORD_SCHEMA.value,
            parse_error_detail=f"{vendor_label} record missing energy measurement value.",
        )


def peek_stream_prefix(stream: BinaryIO, size: int = _DEFAULT_PEEK_BYTES) -> bytes:
    """Peek up to ``size`` bytes from a seekable BinaryIO stream without advancing its cursor."""
    pos = stream.tell()
    data = stream.read(size)
    stream.seek(pos)
    return data
