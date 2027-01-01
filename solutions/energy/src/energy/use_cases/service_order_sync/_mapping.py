"""Pure ServiceOrder payload parsing, domain mapping, and SyncableEntityRecord projection."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from types import MappingProxyType

from energy.domain.models import (
    EnergyEntity,
    EntityRecordLifecycleState,
    ServiceOrder,
    ServiceOrderStatus,
    ServiceOrderType,
)
from entity_map import GemOperation
from entity_sync import ParentEntityRef, SyncableEntityRecord
from seedwork import (
    DomainError,
    JsonDict,
    JsonValue,
    Result,
    ValidationError,
    optional_non_empty_str,
    parse_optional_iso_utc,
)

ALL_SERVICE_ORDER_SYNC_FIELDS: tuple[str, ...] = (
    "external_order_id",
    "service_point_id",
    "order_type",
    "status",
    "meter_serial",
    "premise_id",
    "scheduled_at_utc",
    "completed_at_utc",
)

SERVICE_ORDER_OUTBOUND_ENDPOINTS: Mapping[str, str] = MappingProxyType(
    {
        "sap_isu": "/api/v1/service-orders",
        "oracle_mdm": "/api/v1/service-orders",
        "oms": "/api/v1/service-orders",
    }
)


def parse_order_type(raw: JsonValue) -> ServiceOrderType:
    clean = optional_non_empty_str(raw)
    if clean is not None:
        try:
            return ServiceOrderType(clean.upper())
        except ValueError:
            return ServiceOrderType.MOVE_IN
    return ServiceOrderType.MOVE_IN


def parse_service_order_status(raw: JsonValue, *, op: GemOperation) -> ServiceOrderStatus:
    if op is GemOperation.DELETE:
        return ServiceOrderStatus.CANCELLED
    clean = optional_non_empty_str(raw)
    if clean is not None:
        try:
            return ServiceOrderStatus(clean.upper())
        except ValueError:
            return ServiceOrderStatus.RECEIVED
    return ServiceOrderStatus.RECEIVED


def extract_service_order_parent_ref(payload: JsonDict) -> ParentEntityRef | None:
    sp_id = optional_non_empty_str(payload.get("service_point_id"))
    if sp_id is None:
        return None
    return ParentEntityRef(
        entity_type=EnergyEntity.SERVICE_POINT.value,
        natural_key=sp_id,
        target_field_name="service_point_external_id",
        display_label="Service Point",
    )


def service_order_to_sync_record(order: ServiceOrder) -> SyncableEntityRecord:
    fields = order.to_sync_field_map()
    return SyncableEntityRecord(
        id=order.id,
        entity_type=EnergyEntity.SERVICE_ORDER.value,
        natural_key=order.external_order_id,
        lifecycle_status=order.status.value,
        record_lifecycle_state=order.record_lifecycle_state.value,
        sync_fields=fields,
        group_id=order.group_id,
        source_connection_id=order.source_connection_id,
        external_entity_id=order.external_entity_id,
        is_primary=order.is_primary,
        updated_at_utc=order.updated_at_utc,
        parent_ref=extract_service_order_parent_ref(fields),
    )


def build_service_order(
    *,
    external_order_id: str,
    fields: JsonDict,
    operation: GemOperation,
    group_id: str,
    connection_id: str,
    external_entity_id: str,
    is_primary: bool,
    trace_id: str | None,
    source_event_id: str | None,
    existing_id: str | None,
    now_utc: datetime,
) -> Result[ServiceOrder, DomainError]:
    sp_id = optional_non_empty_str(fields.get("service_point_id"))
    if sp_id is None:
        if operation is GemOperation.DELETE:
            sp_id = external_order_id
        else:
            return Result.fail(
                ValidationError(
                    code="MISSING_SERVICE_POINT_ID",
                    message="ServiceOrder payload requires non-empty service_point_id.",
                    remediation_hint="Include service_point_id in the ServiceOrder payload.",
                )
            )
    status = parse_service_order_status(fields.get("status"), op=operation)
    requested_at = parse_optional_iso_utc(fields.get("requested_at_utc")) or now_utc
    completed_at = parse_optional_iso_utc(fields.get("completed_at_utc"))
    if status is ServiceOrderStatus.COMPLETED and completed_at is None:
        completed_at = max(now_utc, requested_at)
    if status is not ServiceOrderStatus.COMPLETED:
        completed_at = None
    utc_updated = max(now_utc, requested_at, completed_at or requested_at)
    rec_state = (
        EntityRecordLifecycleState.DELETED
        if operation is GemOperation.DELETE
        else EntityRecordLifecycleState.ACTIVE
    )
    return ServiceOrder.create(
        service_order_id=existing_id,
        external_order_id=external_order_id,
        service_point_id=sp_id,
        order_type=parse_order_type(fields.get("order_type")),
        status=status,
        requested_at_utc=requested_at,
        updated_at_utc=utc_updated,
        meter_serial=optional_non_empty_str(fields.get("meter_serial")),
        premise_id=optional_non_empty_str(fields.get("premise_id")),
        scheduled_at_utc=parse_optional_iso_utc(fields.get("scheduled_at_utc")),
        completed_at_utc=completed_at,
        trace_id=trace_id,
        source_event_id=source_event_id,
        source_connection_id=connection_id,
        group_id=group_id,
        external_entity_id=external_entity_id,
        is_primary=is_primary,
        record_lifecycle_state=rec_state,
        payload=fields,
    )
