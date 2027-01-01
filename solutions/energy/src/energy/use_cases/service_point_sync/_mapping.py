"""Pure ServicePoint payload parsing, domain mapping, and SyncableEntityRecord projection."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from types import MappingProxyType

from energy.domain.models import (
    CommodityType,
    EnergyEntity,
    EntityRecordLifecycleState,
    ServicePoint,
    ServicePointLifecycleStatus,
)
from entity_map import GemOperation
from entity_sync import ParentEntityRef, SyncableEntityRecord
from seedwork import DomainError, JsonDict, JsonValue, Result, optional_non_empty_str

ALL_SERVICE_POINT_SYNC_FIELDS: tuple[str, ...] = (
    "service_point_code",
    "premise_code",
    "account_number",
    "commodity_type",
    "voltage_level",
    "service_class",
    "lifecycle_status",
)

SERVICE_POINT_OUTBOUND_ENDPOINTS: Mapping[str, str] = MappingProxyType(
    {
        "sap_isu": "/api/v1/service-points",
        "oracle_mdm": "/api/v1/service-points",
        "oms": "/api/v1/service-points",
        "esri": "/api/v1/service-points",
    }
)


def parse_commodity_type(raw: JsonValue) -> CommodityType:
    clean = optional_non_empty_str(raw)
    if clean is not None:
        try:
            return CommodityType(clean.upper())
        except ValueError:
            return CommodityType.ELECTRIC
    return CommodityType.ELECTRIC


def parse_service_point_lifecycle(
    raw: JsonValue, *, op: GemOperation
) -> ServicePointLifecycleStatus:
    if op is GemOperation.DELETE:
        return ServicePointLifecycleStatus.RETIRED
    clean = optional_non_empty_str(raw)
    if clean is not None:
        try:
            return ServicePointLifecycleStatus(clean.upper())
        except ValueError:
            return ServicePointLifecycleStatus.ENERGIZED
    return ServicePointLifecycleStatus.ENERGIZED


def extract_service_point_parent_ref(payload: JsonDict) -> ParentEntityRef | None:
    prem_code = optional_non_empty_str(payload.get("premise_code"))
    if prem_code is None:
        return None
    return ParentEntityRef(
        entity_type=EnergyEntity.PREMISE.value,
        natural_key=prem_code,
        target_field_name="premise_external_id",
        display_label="Premise",
    )


def service_point_to_sync_record(sp: ServicePoint) -> SyncableEntityRecord:
    fields = sp.to_sync_field_map()
    return SyncableEntityRecord(
        id=sp.id,
        entity_type=EnergyEntity.SERVICE_POINT.value,
        natural_key=sp.service_point_code,
        lifecycle_status=sp.lifecycle_status.value,
        record_lifecycle_state=sp.record_lifecycle_state.value,
        sync_fields=fields,
        group_id=sp.group_id,
        source_connection_id=sp.source_connection_id,
        external_entity_id=sp.external_entity_id,
        is_primary=sp.is_primary,
        updated_at_utc=sp.updated_at_utc,
        parent_ref=extract_service_point_parent_ref(fields),
    )


def build_service_point(
    *,
    service_point_code: str,
    fields: JsonDict,
    operation: GemOperation,
    group_id: str,
    connection_id: str,
    external_entity_id: str,
    is_primary: bool,
    source_event_id: str | None,
    existing_id: str | None,
    now_utc: datetime | None,
) -> Result[ServicePoint, DomainError]:
    rec_state = (
        EntityRecordLifecycleState.DELETED
        if operation is GemOperation.DELETE
        else EntityRecordLifecycleState.ACTIVE
    )
    return ServicePoint.create(
        service_point_id=existing_id,
        service_point_code=service_point_code,
        premise_code=optional_non_empty_str(fields.get("premise_code")),
        account_number=optional_non_empty_str(fields.get("account_number")),
        commodity_type=parse_commodity_type(fields.get("commodity_type")),
        voltage_level=optional_non_empty_str(fields.get("voltage_level")),
        service_class=optional_non_empty_str(fields.get("service_class")),
        lifecycle_status=parse_service_point_lifecycle(
            fields.get("lifecycle_status") or fields.get("status"), op=operation
        ),
        group_id=group_id,
        external_entity_id=external_entity_id,
        is_primary=is_primary,
        record_lifecycle_state=rec_state,
        source_connection_id=connection_id,
        source_event_id=source_event_id,
        updated_at_utc=now_utc,
    )
