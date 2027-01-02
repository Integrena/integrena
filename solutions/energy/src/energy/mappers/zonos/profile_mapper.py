"""Pure zero-I/O mapper converting ZONOS profile JSON envelopes into CanonicalProfileCaptures."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from types import MappingProxyType

from energy.domain.models import (
    DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL,
    CanonicalProfileCapture,
    CanonicalRegisterValue,
    HesProfilePayloadMapperPort,
    ObisCode,
    ProfileReadErrorCode,
)
from seedwork import DomainError, JsonDict, JsonPrimitive, Result, UpstreamFailureError

ZONOS_VENDOR_KEY = "zonos"


def _parse_utc_iso(raw: object, *, field_name: str) -> Result[datetime, DomainError]:
    if not isinstance(raw, str) or not raw.strip():
        return Result.fail(
            UpstreamFailureError(
                code=ProfileReadErrorCode.INTERNAL_ERROR.value,
                message=f"ZONOS capture missing ISO-8601 timestamp '{field_name}'.",
                remediation_hint="Inspect Bronze raw ZONOS response payload.",
            )
        )
    try:
        parsed = datetime.fromisoformat(raw.strip())
    except ValueError:
        return Result.fail(
            UpstreamFailureError(
                code=ProfileReadErrorCode.INTERNAL_ERROR.value,
                message=f"ZONOS capture has invalid timestamp '{raw}' in '{field_name}'.",
                remediation_hint="Inspect Bronze raw ZONOS response payload.",
            )
        )
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return Result.ok(parsed.astimezone(UTC))


def _is_json_primitive(value: object) -> bool:
    return value is None or isinstance(value, (str, int, float, bool))


def map_zonos_profile_envelopes(
    envelopes: Sequence[JsonDict],
    *,
    start_utc: datetime | None = None,
    end_utc: datetime | None = None,
    sentinel_canonical_codes: frozenset[str] = frozenset(
        {DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL}
    ),
    include_vendor_diagnostic_registers: bool = False,
) -> Result[tuple[CanonicalProfileCapture, ...], DomainError]:
    """Map ZONOS ``[{success, value: [...]}]`` envelopes into canonical captures.

    - Rejects any envelope with ``success != True``.
    - Filters captures strictly within ``[start_utc, end_utc)`` when a window is provided.
    - Converts every ``registerId`` via ``ObisCode.parse`` into dotted ``A.B.C.D.E.F``.
    - Excludes diagnostic sentinel registers by default unless ``include_vendor_diagnostic_registers``.
    """
    start_norm = start_utc.astimezone(UTC) if start_utc is not None else None
    end_norm = end_utc.astimezone(UTC) if end_utc is not None else None
    captures: list[CanonicalProfileCapture] = []

    for env_idx, envelope in enumerate(envelopes):
        if envelope.get("success") is not True:
            vendor_msg = str(envelope.get("error") or envelope.get("message") or "success=false")
            return Result.fail(
                UpstreamFailureError(
                    code=ProfileReadErrorCode.INTERNAL_ERROR.value,
                    message=f"ZONOS envelope {env_idx} reported failure: {vendor_msg[:200]}",
                    remediation_hint="Inspect Bronze raw ZONOS payload and HES logs.",
                )
            )
        raw_records = envelope.get("value")
        if not isinstance(raw_records, list):
            return Result.fail(
                UpstreamFailureError(
                    code=ProfileReadErrorCode.INTERNAL_ERROR.value,
                    message=f"ZONOS envelope {env_idx} 'value' must be a JSON array.",
                    remediation_hint="Inspect Bronze raw ZONOS response payload.",
                )
            )
        for rec_idx, record in enumerate(raw_records):
            if not isinstance(record, dict):
                return Result.fail(
                    UpstreamFailureError(
                        code=ProfileReadErrorCode.INTERNAL_ERROR.value,
                        message=f"ZONOS capture [{env_idx}][{rec_idx}] is not a JSON object.",
                        remediation_hint="Inspect Bronze raw ZONOS response payload.",
                    )
                )
            raw_captured = record.get("capturedAt")
            cap_ts_res = _parse_utc_iso(raw_captured, field_name="capturedAt")
            if cap_ts_res.is_err:
                return Result.fail(cap_ts_res.unwrap_err())
            meter_at_utc = cap_ts_res.unwrap()

            if start_norm is not None and meter_at_utc < start_norm:
                continue
            if end_norm is not None and meter_at_utc >= end_norm:
                continue

            raw_values = record.get("meteredValues")
            if not isinstance(raw_values, list):
                return Result.fail(
                    UpstreamFailureError(
                        code=ProfileReadErrorCode.INTERNAL_ERROR.value,
                        message=f"ZONOS capture [{env_idx}][{rec_idx}] missing meteredValues array.",
                        remediation_hint="Inspect Bronze raw ZONOS response payload.",
                    )
                )
            mapped_vals: list[CanonicalRegisterValue] = []
            for val_idx, mv in enumerate(raw_values):
                if not isinstance(mv, dict):
                    return Result.fail(
                        UpstreamFailureError(
                            code=ProfileReadErrorCode.INTERNAL_ERROR.value,
                            message=f"ZONOS meteredValues[{val_idx}] is not a JSON object.",
                            remediation_hint="Inspect Bronze raw ZONOS response payload.",
                        )
                    )
                raw_reg = mv.get("registerId")
                if not isinstance(raw_reg, str):
                    return Result.fail(
                        UpstreamFailureError(
                            code=ProfileReadErrorCode.INTERNAL_ERROR.value,
                            message=f"ZONOS meteredValues[{val_idx}] missing registerId string.",
                            remediation_hint="Inspect Bronze raw ZONOS response payload.",
                        )
                    )
                obis_res = ObisCode.parse(raw_reg)
                if obis_res.is_err:
                    return Result.fail(
                        UpstreamFailureError(
                            code=ProfileReadErrorCode.INTERNAL_ERROR.value,
                            message=f"ZONOS emitted invalid OBIS register '{raw_reg}'.",
                            remediation_hint=obis_res.unwrap_err().remediation_hint,
                        )
                    )
                obis = obis_res.unwrap()
                if (
                    not include_vendor_diagnostic_registers
                    and obis.canonical in sentinel_canonical_codes
                ):
                    continue

                raw_measured = mv.get("measuredAt")
                if not raw_measured or raw_measured == raw_captured:
                    measured_at_utc = meter_at_utc
                else:
                    meas_res = _parse_utc_iso(raw_measured, field_name="measuredAt")
                    if meas_res.is_err:
                        return Result.fail(meas_res.unwrap_err())
                    measured_at_utc = meas_res.unwrap()

                raw_value = mv.get("value")
                if not _is_json_primitive(raw_value):
                    return Result.fail(
                        UpstreamFailureError(
                            code=ProfileReadErrorCode.INTERNAL_ERROR.value,
                            message=f"ZONOS register '{obis.dotted}' has non-primitive value.",
                            remediation_hint="Inspect Bronze raw ZONOS response payload.",
                        )
                    )
                typed_value: JsonPrimitive = (
                    raw_value
                    if isinstance(raw_value, (str, int, float, bool)) or raw_value is None
                    else str(raw_value)
                )
                unit = str(mv.get("unit") or "1").strip() or "1"
                mapped_vals.append(
                    CanonicalRegisterValue(
                        obis_dotted=obis.dotted,
                        obis_canonical=obis.canonical,
                        value=typed_value,
                        unit=unit,
                        captured_at_utc=measured_at_utc,
                    )
                )
            captures.append(
                CanonicalProfileCapture(
                    meter_at_utc=meter_at_utc,
                    values=tuple(mapped_vals),
                )
            )
    return Result.ok(tuple(captures))


class ZonosProfilePayloadMapper(HesProfilePayloadMapperPort):
    """OCP mapper translating raw ZONOS profile envelopes to canonical captures."""

    @property
    def vendor_key(self) -> str:
        return ZONOS_VENDOR_KEY

    def map_envelopes(
        self,
        envelopes: Sequence[JsonDict],
        *,
        start_utc: datetime | None,
        end_utc: datetime | None,
        sentinel_canonical_codes: frozenset[str],
        include_vendor_diagnostic_registers: bool,
    ) -> Result[tuple[CanonicalProfileCapture, ...], DomainError]:
        return map_zonos_profile_envelopes(
            envelopes,
            start_utc=start_utc,
            end_utc=end_utc,
            sentinel_canonical_codes=sentinel_canonical_codes,
            include_vendor_diagnostic_registers=include_vendor_diagnostic_registers,
        )


def build_hes_profile_payload_mappers() -> Mapping[str, HesProfilePayloadMapperPort]:
    """Return the immutable OCP registry of pure vendor HES profile payload mappers."""
    return MappingProxyType({ZONOS_VENDOR_KEY: ZonosProfilePayloadMapper()})


__all__ = [
    "ZONOS_VENDOR_KEY",
    "ZonosProfilePayloadMapper",
    "build_hes_profile_payload_mappers",
    "map_zonos_profile_envelopes",
]
