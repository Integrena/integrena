"""Pure GridTopology domain model separating GIS electrical network from MeterAsset data."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum

from energy.domain.models.entities import EntityRecordLifecycleState
from energy.domain.models.ids import EnergyIdPrefix
from seedwork import (
    DomainError,
    JsonValue,
    Result,
    ValidationError,
    generate_id,
    optional_non_empty_str,
)
from seedwork.validation import normalize_optional_utc


class PhaseConfiguration(StrEnum):
    """Electrical phase configuration for GIS GridTopology."""

    A = "A"
    B = "B"
    C = "C"
    AB = "AB"
    BC = "BC"
    CA = "CA"
    ABC = "ABC"


@dataclass(frozen=True)
class GridTopology:
    """Standardized per-app GIS electrical connectivity linked across apps by ``group_id``."""

    id: str
    service_point_code: str
    substation_id: str | None = None
    feeder_id: str | None = None
    transformer_id: str | None = None
    phase_configuration: PhaseConfiguration | None = None
    group_id: str | None = None
    external_entity_id: str | None = None
    is_primary: bool = True
    record_lifecycle_state: EntityRecordLifecycleState = EntityRecordLifecycleState.ACTIVE
    source_connection_id: str | None = None
    source_event_id: str | None = None
    updated_at_utc: datetime | None = None

    @classmethod
    def create(
        cls,
        *,
        service_point_code: str,
        substation_id: str | None = None,
        feeder_id: str | None = None,
        transformer_id: str | None = None,
        phase_configuration: PhaseConfiguration | None = None,
        group_id: str | None = None,
        external_entity_id: str | None = None,
        is_primary: bool = True,
        record_lifecycle_state: EntityRecordLifecycleState = EntityRecordLifecycleState.ACTIVE,
        source_connection_id: str | None = None,
        source_event_id: str | None = None,
        updated_at_utc: datetime | None = None,
        topology_id: str | None = None,
    ) -> Result[GridTopology, DomainError]:
        clean_sp = service_point_code.strip()
        if not clean_sp:
            return Result.fail(
                ValidationError(
                    code="INVALID_GRID_TOPOLOGY",
                    message="service_point_code must be non-empty.",
                    remediation_hint="Provide the ServicePoint business code when persisting GIS GridTopology.",
                )
            )
        upd_res = normalize_optional_utc(updated_at_utc, field_name="updated_at_utc")
        if upd_res.is_err:
            return Result.fail(upd_res.unwrap_err())
        return Result.ok(
            cls(
                id=(
                    optional_non_empty_str(topology_id) or generate_id(EnergyIdPrefix.GRID_TOPOLOGY)
                ),
                service_point_code=clean_sp,
                substation_id=optional_non_empty_str(substation_id),
                feeder_id=optional_non_empty_str(feeder_id),
                transformer_id=optional_non_empty_str(transformer_id),
                phase_configuration=phase_configuration,
                group_id=optional_non_empty_str(group_id),
                external_entity_id=optional_non_empty_str(external_entity_id),
                is_primary=is_primary,
                record_lifecycle_state=record_lifecycle_state,
                source_connection_id=optional_non_empty_str(source_connection_id),
                source_event_id=optional_non_empty_str(source_event_id),
                updated_at_utc=upd_res.unwrap(),
            )
        )

    def to_sync_field_map(self) -> dict[str, JsonValue]:
        """Return normalized canonical fields for route-projected hashing and 2-way diffing."""
        return {
            "service_point_code": self.service_point_code,
            "substation_id": self.substation_id,
            "feeder_id": self.feeder_id,
            "transformer_id": self.transformer_id,
            "phase_configuration": (
                self.phase_configuration.value if self.phase_configuration is not None else None
            ),
        }


__all__ = ["GridTopology", "PhaseConfiguration"]
