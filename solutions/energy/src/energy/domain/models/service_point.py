"""Pure IEC 61968 CIM ServicePoint (Physical Delivery Point) domain model (per-app canonical)."""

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


class CommodityType(StrEnum):
    """Metered commodity delivered at a ServicePoint."""

    ELECTRIC = "ELECTRIC"
    GAS = "GAS"
    WATER = "WATER"


class ServicePointLifecycleStatus(StrEnum):
    """Operational energization lifecycle state of a utility ServicePoint."""

    PROVISIONED = "PROVISIONED"
    ENERGIZED = "ENERGIZED"
    DE_ENERGIZED = "DE_ENERGIZED"
    RETIRED = "RETIRED"


@dataclass(frozen=True)
class ServicePoint:
    """Standardized per-app utility ServicePoint linked across apps by ``group_id``.

    References its Premise and Consumer by business keys (``premise_code``,
    ``account_number``) without database FKs, because upstream entities sync
    independently and out of order.
    """

    id: str
    service_point_code: str
    premise_code: str | None = None
    account_number: str | None = None
    commodity_type: CommodityType = CommodityType.ELECTRIC
    voltage_level: str | None = None
    service_class: str | None = None
    lifecycle_status: ServicePointLifecycleStatus = ServicePointLifecycleStatus.ENERGIZED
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
        premise_code: str | None = None,
        account_number: str | None = None,
        commodity_type: CommodityType = CommodityType.ELECTRIC,
        voltage_level: str | None = None,
        service_class: str | None = None,
        lifecycle_status: ServicePointLifecycleStatus = ServicePointLifecycleStatus.ENERGIZED,
        group_id: str | None = None,
        external_entity_id: str | None = None,
        is_primary: bool = True,
        record_lifecycle_state: EntityRecordLifecycleState = EntityRecordLifecycleState.ACTIVE,
        source_connection_id: str | None = None,
        source_event_id: str | None = None,
        updated_at_utc: datetime | None = None,
        service_point_id: str | None = None,
    ) -> Result[ServicePoint, DomainError]:
        clean_code = service_point_code.strip()
        if not clean_code:
            return Result.fail(
                ValidationError(
                    code="INVALID_SERVICE_POINT_CODE",
                    message="service_point_code must be non-empty.",
                    remediation_hint="Provide a non-blank service point identifier from CIS.",
                )
            )
        upd_res = normalize_optional_utc(updated_at_utc, field_name="updated_at_utc")
        if upd_res.is_err:
            return Result.fail(upd_res.unwrap_err())
        return Result.ok(
            cls(
                id=(
                    optional_non_empty_str(service_point_id)
                    or generate_id(EnergyIdPrefix.SERVICE_POINT)
                ),
                service_point_code=clean_code,
                premise_code=optional_non_empty_str(premise_code),
                account_number=optional_non_empty_str(account_number),
                commodity_type=commodity_type,
                voltage_level=optional_non_empty_str(voltage_level),
                service_class=optional_non_empty_str(service_class),
                lifecycle_status=lifecycle_status,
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
            "premise_code": self.premise_code,
            "account_number": self.account_number,
            "commodity_type": self.commodity_type.value,
            "voltage_level": self.voltage_level,
            "service_class": self.service_class,
            "lifecycle_status": self.lifecycle_status.value,
        }


__all__ = ["CommodityType", "ServicePoint", "ServicePointLifecycleStatus"]
