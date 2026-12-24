"""IEC 62056-61 (OBIS) + IEC 61968-9 canonical meter reading domain model."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from enum import StrEnum

from seedwork import DomainError, Result, ValidationError


class ProfileType(StrEnum):
    """Distinguishes interval load profiles from daily/monthly billing snapshots."""

    INTERVAL_LOAD = "INTERVAL_LOAD"
    DAILY_BILLING = "DAILY_BILLING"
    MONTHLY_BILLING = "MONTHLY_BILLING"
    INSTANTANEOUS = "INSTANTANEOUS"


class ReadingKind(StrEnum):
    """Normalized physical quantity mapped from DLMS/COSEM OBIS codes or MultiSpeak channels."""

    ACTIVE_ENERGY_IMPORT = "ACTIVE_ENERGY_IMPORT"
    ACTIVE_ENERGY_EXPORT = "ACTIVE_ENERGY_EXPORT"
    APPARENT_ENERGY_IMPORT = "APPARENT_ENERGY_IMPORT"
    REACTIVE_ENERGY_Q1_Q4 = "REACTIVE_ENERGY_Q1_Q4"
    MAX_DEMAND_ACTIVE = "MAX_DEMAND_ACTIVE"
    MAX_DEMAND_APPARENT = "MAX_DEMAND_APPARENT"
    POWER_FACTOR = "POWER_FACTOR"
    VOLTAGE_AVG = "VOLTAGE_AVG"
    POWER_ON_DURATION = "POWER_ON_DURATION"
    VENDOR_DIAGNOSTIC = "VENDOR_DIAGNOSTIC"


class QualityFlag(StrEnum):
    """Reading validation & lifecycle quality flags."""

    VALIDATED = "VALIDATED"
    ESTIMATED = "ESTIMATED"
    RAW_UNVALIDATED = "RAW_UNVALIDATED"
    POWER_FAIL_PARTIAL = "POWER_FAIL_PARTIAL"
    DST_AMBIGUOUS_RESOLVED = "DST_AMBIGUOUS_RESOLVED"
    REGISTER_ROLLOVER_ADJUSTED = "REGISTER_ROLLOVER_ADJUSTED"


class QuarantineReasonCode(StrEnum):
    """Typed Pre-VEE quarantine reason codes with customer-support remediation hints."""

    UNKNOWN_METER_ASSET = "UNKNOWN_METER_ASSET"
    INVALID_TIMESTAMP = "INVALID_TIMESTAMP"
    AMBIGUOUS_DST_MISSING_OFFSET = "AMBIGUOUS_DST_MISSING_OFFSET"
    NEGATIVE_CONSUMPTION_VALUE = "NEGATIVE_CONSUMPTION_VALUE"
    IMPLAUSIBLE_SPIKE_THRESHOLD = "IMPLAUSIBLE_SPIKE_THRESHOLD"
    UNSUPPORTED_UNIT_OR_OBIS = "UNSUPPORTED_UNIT_OR_OBIS"
    MALFORMED_RECORD_SCHEMA = "MALFORMED_RECORD_SCHEMA"

    @property
    def remediation_hint(self) -> str:
        hints: dict[QuarantineReasonCode, str] = {
            QuarantineReasonCode.UNKNOWN_METER_ASSET: (
                "Meter serial is missing from Meter Asset Directory. Sync MeterAsset from CIS, "
                "then click Reprocess Quarantine."
            ),
            QuarantineReasonCode.INVALID_TIMESTAMP: (
                "Timestamp is invalid or falls in a non-existent DST Spring-Forward gap. "
                "Verify HES timezone settings or apply an audited override."
            ),
            QuarantineReasonCode.AMBIGUOUS_DST_MISSING_OFFSET: (
                "DST Fall-Back timestamp lacks UTC offset. Confirm fold ordering policy and replay."
            ),
            QuarantineReasonCode.NEGATIVE_CONSUMPTION_VALUE: (
                "Negative reading on unidirectional meter. Verify if meter is solar bi-directional "
                "in MeterAsset or flag as tamper."
            ),
            QuarantineReasonCode.IMPLAUSIBLE_SPIKE_THRESHOLD: (
                "Reading exceeded configured plausibility threshold. Inspect raw payload snippet."
            ),
            QuarantineReasonCode.UNSUPPORTED_UNIT_OR_OBIS: (
                "Register OBIS code or unit is unmapped. Register mapping in utility OBIS registry "
                "and replay from raw payload."
            ),
            QuarantineReasonCode.MALFORMED_RECORD_SCHEMA: (
                "Source record failed schema parsing. Inspect raw payload snippet and contact source system."
            ),
        }
        return hints[self]


@dataclass(frozen=True)
class CanonicalMeterReading:
    """Canonical reading preserving dual capture/measurement timestamps, OBIS, and revision."""

    meter_serial: str
    service_point_id: str | None
    profile_type: ProfileType
    obis_code: str
    reading_kind: ReadingKind
    tariff_tier: int
    captured_at_utc: datetime
    measured_at_utc: datetime
    interval_start_utc: datetime | None
    local_timestamp: str
    is_dst_transition: bool
    value: Decimal
    unit: str
    revision: int
    status_word: int
    reading_reason: int | None
    data_source: int | None
    quality_flag: QualityFlag
    source_hes: str
    source_batch_id: str

    @classmethod
    def create(
        cls,
        *,
        meter_serial: str,
        service_point_id: str | None,
        profile_type: ProfileType,
        obis_code: str,
        reading_kind: ReadingKind,
        tariff_tier: int,
        captured_at_utc: datetime,
        measured_at_utc: datetime,
        interval_start_utc: datetime | None,
        local_timestamp: str,
        is_dst_transition: bool,
        value: Decimal,
        unit: str,
        revision: int,
        status_word: int,
        reading_reason: int | None,
        data_source: int | None,
        quality_flag: QualityFlag,
        source_hes: str,
        source_batch_id: str,
    ) -> Result[CanonicalMeterReading, DomainError]:
        if revision < 0:
            return Result.fail(
                ValidationError(
                    code="INVALID_REVISION",
                    message=f"Reading revision must be >= 0, got {revision}.",
                    remediation_hint="Inspect HES payload revision field for negative/corrupt values.",
                )
            )
        if captured_at_utc.tzinfo is None or measured_at_utc.tzinfo is None:
            return Result.fail(
                ValidationError(
                    code="NAIVE_TIMESTAMP",
                    message="captured_at_utc and measured_at_utc must be timezone-aware UTC.",
                    remediation_hint="Normalize vendor timestamps to UTC before creating CanonicalMeterReading.",
                )
            )
        return Result.ok(
            cls(
                meter_serial=meter_serial.strip(),
                service_point_id=service_point_id,
                profile_type=profile_type,
                obis_code=obis_code.strip(),
                reading_kind=reading_kind,
                tariff_tier=tariff_tier,
                captured_at_utc=captured_at_utc,
                measured_at_utc=measured_at_utc,
                interval_start_utc=interval_start_utc,
                local_timestamp=local_timestamp,
                is_dst_transition=is_dst_transition,
                value=value,
                unit=unit.strip(),
                revision=revision,
                status_word=status_word,
                reading_reason=reading_reason,
                data_source=data_source,
                quality_flag=quality_flag,
                source_hes=source_hes.strip(),
                source_batch_id=source_batch_id.strip(),
            )
        )
