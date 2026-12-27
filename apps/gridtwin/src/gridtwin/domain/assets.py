"""Pure dynamic meter, billing account, and outage incident models for GridTwin."""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum

from seedwork import JsonDict


class MeterBreakerState(StrEnum):
    """Physical relay/energization state of an individual smart meter."""

    CLOSED = "CLOSED"
    OPEN_REMOTE = "OPEN_REMOTE"
    DE_ENERGIZED_FAULT = "DE_ENERGIZED_FAULT"


class CommsState(StrEnum):
    """AMI head-end communications reachability of an individual smart meter."""

    ONLINE = "ONLINE"
    SILENT_DROP = "SILENT_DROP"


class PremiseClass(StrEnum):
    """Customer load class governing diurnal/seasonal physics curves."""

    RESIDENTIAL = "RESIDENTIAL"
    COMMERCIAL = "COMMERCIAL"
    INDUSTRIAL = "INDUSTRIAL"


class OutageAssetType(StrEnum):
    """Electrical asset tier associated with an OutageIncidentRecord."""

    TRANSFORMER = "TRANSFORMER"
    FEEDER = "FEEDER"


@dataclass(frozen=True)
class MeterDynamicState:
    """Stateful electrical, communications, theft, and register state for one meter."""

    meter_serial: str
    service_point_code: str
    account_number: str
    hes_vendor: str
    premise_class: PremiseClass = PremiseClass.RESIDENTIAL
    iana_timezone: str = "America/Chicago"
    ct_pt_multiplier: float = 1.0
    is_solar_bidirectional: bool = False
    has_ev_charger: bool = False
    medical_baseline: bool = False
    breaker_state: MeterBreakerState = MeterBreakerState.CLOSED
    comms_state: CommsState = CommsState.ONLINE
    theft_bypass_ratio: float = 0.0
    last_register_kwh: float = 10_000.0
    variance_factor: float = 1.0

    def __post_init__(self) -> None:
        if not self.meter_serial.strip():
            raise ValueError("meter_serial must be non-empty")
        if not math.isfinite(self.ct_pt_multiplier) or self.ct_pt_multiplier <= 0.0:
            raise ValueError("ct_pt_multiplier must be finite and > 0")
        if not math.isfinite(self.theft_bypass_ratio) or not (
            0.0 <= self.theft_bypass_ratio <= 0.95
        ):
            raise ValueError("theft_bypass_ratio must be finite in [0.0, 0.95]")
        if not math.isfinite(self.last_register_kwh) or self.last_register_kwh < 0.0:
            raise ValueError("last_register_kwh must be finite and >= 0")
        if not math.isfinite(self.variance_factor) or self.variance_factor <= 0.0:
            raise ValueError("variance_factor must be finite and > 0")

    def to_json_dict(self) -> JsonDict:
        return {
            "meter_serial": self.meter_serial,
            "service_point_code": self.service_point_code,
            "account_number": self.account_number,
            "hes_vendor": self.hes_vendor,
            "premise_class": self.premise_class.value,
            "iana_timezone": self.iana_timezone,
            "ct_pt_multiplier": self.ct_pt_multiplier,
            "is_solar_bidirectional": self.is_solar_bidirectional,
            "has_ev_charger": self.has_ev_charger,
            "medical_baseline": self.medical_baseline,
            "breaker_state": self.breaker_state.value,
            "comms_state": self.comms_state.value,
            "theft_bypass_ratio": round(self.theft_bypass_ratio, 4),
            "last_register_kwh": round(self.last_register_kwh, 3),
            "variance_factor": round(self.variance_factor, 4),
        }


@dataclass(frozen=True)
class BillingAccountState:
    """Live CIS billing and protection status for a customer account."""

    account_number: str
    arrears_usd: float = 0.0
    is_paid_in_full: bool = False
    is_life_support: bool = False
    is_critical_infrastructure: bool = False
    has_active_dispute_or_payment_plan: bool = False
    last_payment_utc: datetime | None = None

    def __post_init__(self) -> None:
        if not self.account_number.strip():
            raise ValueError("account_number must be non-empty")
        if not math.isfinite(self.arrears_usd) or self.arrears_usd < 0.0:
            raise ValueError("arrears_usd must be finite and >= 0")
        if self.last_payment_utc is not None and (
            self.last_payment_utc.tzinfo is None or self.last_payment_utc.utcoffset() is None
        ):
            raise ValueError("last_payment_utc must be timezone-aware UTC")

    def to_json_dict(self) -> JsonDict:
        return {
            "account_number": self.account_number,
            "arrears_usd": round(self.arrears_usd, 2),
            "is_paid_in_full": self.is_paid_in_full,
            "is_life_support": self.is_life_support,
            "is_critical_infrastructure": self.is_critical_infrastructure,
            "has_active_dispute_or_payment_plan": self.has_active_dispute_or_payment_plan,
            "last_payment_utc": (
                self.last_payment_utc.astimezone(UTC).isoformat()
                if self.last_payment_utc is not None
                else None
            ),
        }


@dataclass(frozen=True)
class OutageIncidentRecord:
    """Stateful outage incident used for IEEE 1366 reliability calculation & OMS verification."""

    outage_id: str
    asset_type: OutageAssetType
    asset_id: str
    affected_meter_serials: tuple[str, ...]
    started_at_utc: datetime
    restored_at_utc: datetime | None = None
    root_cause_code: str = "EQUIPMENT_FAULT"
    is_major_event: bool = False

    def __post_init__(self) -> None:
        if not self.outage_id.strip() or not self.asset_id.strip():
            raise ValueError("outage_id and asset_id must be non-empty")
        if self.started_at_utc.tzinfo is None or self.started_at_utc.utcoffset() is None:
            raise ValueError("started_at_utc must be timezone-aware UTC")
        if self.restored_at_utc is not None:
            if self.restored_at_utc.tzinfo is None or self.restored_at_utc.utcoffset() is None:
                raise ValueError("restored_at_utc must be timezone-aware UTC")
            if self.restored_at_utc < self.started_at_utc:
                raise ValueError("restored_at_utc must be >= started_at_utc")

    def duration_minutes(self, *, as_of_utc: datetime | None = None) -> float:
        """Compute interruption duration in minutes using restored_at_utc or as_of_utc."""
        end_utc = self.restored_at_utc or as_of_utc
        if end_utc is None:
            return 0.0
        delta = (end_utc.astimezone(UTC) - self.started_at_utc.astimezone(UTC)).total_seconds()
        return max(0.0, delta / 60.0)

    def to_json_dict(self) -> JsonDict:
        return {
            "outage_id": self.outage_id,
            "asset_type": self.asset_type.value,
            "asset_id": self.asset_id,
            "affected_meter_count": len(self.affected_meter_serials),
            "affected_meter_serials": list(self.affected_meter_serials),
            "started_at_utc": self.started_at_utc.astimezone(UTC).isoformat(),
            "restored_at_utc": (
                self.restored_at_utc.astimezone(UTC).isoformat()
                if self.restored_at_utc is not None
                else None
            ),
            "root_cause_code": self.root_cause_code,
            "is_major_event": self.is_major_event,
        }


__all__ = [
    "BillingAccountState",
    "CommsState",
    "MeterBreakerState",
    "MeterDynamicState",
    "OutageAssetType",
    "OutageIncidentRecord",
    "PremiseClass",
]
