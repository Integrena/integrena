"""Pure topology domain models and SCD Type-2 edge value objects for GridTwin."""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum

from seedwork import JsonDict


class FeederBreakerState(StrEnum):
    """Electrical breaker state for a distribution feeder."""

    CLOSED = "CLOSED"
    TRIPPED = "TRIPPED"
    LOCKED_OUT = "LOCKED_OUT"


class TransformerStatus(StrEnum):
    """Health and energization state for a distribution transformer."""

    HEALTHY = "HEALTHY"
    OVERLOADED = "OVERLOADED"
    TRIPPED = "TRIPPED"


@dataclass(frozen=True)
class SubstationState:
    """State of a primary utility substation."""

    substation_id: str
    nominal_voltage_kv: float = 13.8
    feeder_loss_factor: float = 0.025

    def __post_init__(self) -> None:
        if not self.substation_id.strip():
            raise ValueError("substation_id must be non-empty")
        if not math.isfinite(self.nominal_voltage_kv) or self.nominal_voltage_kv <= 0.0:
            raise ValueError("nominal_voltage_kv must be finite and > 0")
        if not math.isfinite(self.feeder_loss_factor) or not (0.0 <= self.feeder_loss_factor < 0.5):
            raise ValueError("feeder_loss_factor must be finite in [0.0, 0.5)")

    def to_json_dict(self) -> JsonDict:
        return {
            "substation_id": self.substation_id,
            "nominal_voltage_kv": self.nominal_voltage_kv,
            "feeder_loss_factor": self.feeder_loss_factor,
        }


@dataclass(frozen=True)
class FeederState:
    """State of a distribution feeder under a substation."""

    feeder_id: str
    substation_id: str
    breaker_state: FeederBreakerState = FeederBreakerState.CLOSED
    weather_zone: str = "ZONE-NORTH"

    def __post_init__(self) -> None:
        if not self.feeder_id.strip() or not self.substation_id.strip():
            raise ValueError("feeder_id and substation_id must be non-empty")

    @property
    def is_energized(self) -> bool:
        return self.breaker_state is FeederBreakerState.CLOSED

    def to_json_dict(self) -> JsonDict:
        return {
            "feeder_id": self.feeder_id,
            "substation_id": self.substation_id,
            "breaker_state": self.breaker_state.value,
            "weather_zone": self.weather_zone,
        }


@dataclass(frozen=True)
class TransformerState:
    """State of a distribution transformer feeding downstream service points."""

    transformer_id: str
    feeder_id: str
    substation_id: str
    rated_kva: float = 75.0
    tech_loss_factor: float = 0.03
    oil_temp_c: float = 48.0
    tap_position: int = 0
    status: TransformerStatus = TransformerStatus.HEALTHY

    def __post_init__(self) -> None:
        if (
            not self.transformer_id.strip()
            or not self.feeder_id.strip()
            or not self.substation_id.strip()
        ):
            raise ValueError("transformer_id, feeder_id, and substation_id must be non-empty")
        if not math.isfinite(self.rated_kva) or self.rated_kva <= 0.0:
            raise ValueError("rated_kva must be finite and > 0")
        if not math.isfinite(self.tech_loss_factor) or not (0.0 <= self.tech_loss_factor < 0.5):
            raise ValueError("tech_loss_factor must be finite in [0.0, 0.5)")
        if not math.isfinite(self.oil_temp_c):
            raise ValueError("oil_temp_c must be finite")

    @property
    def is_energized(self) -> bool:
        return self.status is not TransformerStatus.TRIPPED

    def to_json_dict(self) -> JsonDict:
        return {
            "transformer_id": self.transformer_id,
            "feeder_id": self.feeder_id,
            "substation_id": self.substation_id,
            "rated_kva": self.rated_kva,
            "tech_loss_factor": self.tech_loss_factor,
            "oil_temp_c": round(self.oil_temp_c, 2),
            "tap_position": self.tap_position,
            "status": self.status.value,
        }


@dataclass(frozen=True)
class Scd2TopologyEdge:
    """Slowly Changing Dimension Type-2 edge binding a ServicePoint to its electrical parents."""

    service_point_code: str
    substation_id: str
    feeder_id: str
    transformer_id: str
    phase_configuration: str
    valid_from_utc: datetime
    valid_to_utc: datetime | None = None

    def __post_init__(self) -> None:
        if not self.service_point_code.strip():
            raise ValueError("service_point_code must be non-empty")
        if self.valid_from_utc.tzinfo is None or self.valid_from_utc.utcoffset() is None:
            raise ValueError("valid_from_utc must be timezone-aware UTC")
        if self.valid_to_utc is not None:
            if self.valid_to_utc.tzinfo is None or self.valid_to_utc.utcoffset() is None:
                raise ValueError("valid_to_utc must be timezone-aware UTC")
            if self.valid_to_utc <= self.valid_from_utc:
                raise ValueError("valid_to_utc must be strictly greater than valid_from_utc")

    @property
    def is_current(self) -> bool:
        return self.valid_to_utc is None

    def is_active_at(self, timestamp_utc: datetime) -> bool:
        """Return True iff ``valid_from_utc <= timestamp_utc < valid_to_utc`` (or open-ended)."""
        ts = timestamp_utc.astimezone(UTC)
        start = self.valid_from_utc.astimezone(UTC)
        if ts < start:
            return False
        if self.valid_to_utc is None:
            return True
        return ts < self.valid_to_utc.astimezone(UTC)

    def close_at(self, closed_at_utc: datetime) -> Scd2TopologyEdge:
        """Return a closed copy of this edge ending at ``closed_at_utc``."""
        return Scd2TopologyEdge(
            service_point_code=self.service_point_code,
            substation_id=self.substation_id,
            feeder_id=self.feeder_id,
            transformer_id=self.transformer_id,
            phase_configuration=self.phase_configuration,
            valid_from_utc=self.valid_from_utc.astimezone(UTC),
            valid_to_utc=closed_at_utc.astimezone(UTC),
        )

    def to_json_dict(self) -> JsonDict:
        return {
            "service_point_code": self.service_point_code,
            "substation_id": self.substation_id,
            "feeder_id": self.feeder_id,
            "transformer_id": self.transformer_id,
            "phase_configuration": self.phase_configuration,
            "valid_from_utc": self.valid_from_utc.astimezone(UTC).isoformat(),
            "valid_to_utc": (
                self.valid_to_utc.astimezone(UTC).isoformat()
                if self.valid_to_utc is not None
                else None
            ),
        }


__all__ = [
    "FeederBreakerState",
    "FeederState",
    "Scd2TopologyEdge",
    "SubstationState",
    "TransformerState",
    "TransformerStatus",
]
