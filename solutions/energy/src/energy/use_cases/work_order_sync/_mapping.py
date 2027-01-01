"""Pure WorkOrder payload parsing, domain mapping, and SyncableEntityRecord projection."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from types import MappingProxyType

from energy.domain.models import (
    EnergyEntity,
    EntityRecordLifecycleState,
    WorkOrder,
    WorkOrderPriority,
    WorkOrderStatus,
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

ALL_WORK_ORDER_SYNC_FIELDS: tuple[str, ...] = (
    "external_work_order_id",
    "service_point_id",
    "work_type",
    "status",
    "priority",
    "meter_serial",
    "premise_id",
    "assigned_crew",
    "completed_at_utc",
)

WORK_ORDER_OUTBOUND_ENDPOINTS: Mapping[str, str] = MappingProxyType(
    {
        "sap_isu": "/api/v1/work-orders",
        "oms": "/api/v1/work-orders",
    }
)


def parse_work_order_status(raw: JsonValue, *, op: GemOperation) -> WorkOrderStatus:
    if op is GemOperation.DELETE:
        return WorkOrderStatus.CANCELLED
    clean = optional_non_empty_str(raw)
    if clean is not None:
        try:
            return WorkOrderStatus(clean.upper())
        except ValueError:
            return WorkOrderStatus.OPEN
    return WorkOrderStatus.OPEN


def parse_work_order_priority(raw: JsonValue) -> WorkOrderPriority:
    if isinstance(raw, int) and not isinstance(raw, bool):
        try:
            return WorkOrderPriority(raw)
        except ValueError:
            return WorkOrderPriority.NORMAL
    if isinstance(raw, str) and raw.strip().isdigit():
        try:
            return WorkOrderPriority(int(raw.strip()))
        except ValueError:
            return WorkOrderPriority.NORMAL
    return WorkOrderPriority.NORMAL


def extract_work_order_parent_ref(payload: JsonDict) -> ParentEntityRef | None:
    sp_id = optional_non_empty_str(payload.get("service_point_id"))
    if sp_id is None:
        return None
    return ParentEntityRef(
        entity_type=EnergyEntity.SERVICE_POINT.value,
        natural_key=sp_id,
        target_field_name="service_point_external_id",
        display_label="Service Point",
    )


def work_order_to_sync_record(order: WorkOrder) -> SyncableEntityRecord:
    fields = order.to_sync_field_map()
    return SyncableEntityRecord(
        id=order.id,
        entity_type=EnergyEntity.WORK_ORDER.value,
        natural_key=order.external_work_order_id,
        lifecycle_status=order.status.value,
        record_lifecycle_state=order.record_lifecycle_state.value,
        sync_fields=fields,
        group_id=order.group_id,
        source_connection_id=order.source_connection_id,
        external_entity_id=order.external_entity_id,
        is_primary=order.is_primary,
        updated_at_utc=order.updated_at_utc,
        parent_ref=extract_work_order_parent_ref(fields),
    )


def build_work_order(
    *,
    external_work_order_id: str,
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
) -> Result[WorkOrder, DomainError]:
    sp_id = optional_non_empty_str(fields.get("service_point_id"))
    if sp_id is None:
        if operation is not GemOperation.DELETE:
            return Result.fail(
                ValidationError(
                    code="MISSING_SERVICE_POINT_ID",
                    message="WorkOrder payload requires non-empty service_point_id.",
                    remediation_hint="Include service_point_id in the WorkOrder payload.",
                )
            )
        sp_id = external_work_order_id
    work_type = optional_non_empty_str(fields.get("work_type")) or "FIELD_INSPECTION"
    status = parse_work_order_status(fields.get("status"), op=operation)
    created_at = parse_optional_iso_utc(fields.get("created_at_utc")) or now_utc
    completed_at = parse_optional_iso_utc(fields.get("completed_at_utc"))
    if status is WorkOrderStatus.COMPLETED and completed_at is None:
        completed_at = max(now_utc, created_at)
    if status is not WorkOrderStatus.COMPLETED:
        completed_at = None
    utc_updated = max(now_utc, created_at, completed_at or created_at)
    rec_state = (
        EntityRecordLifecycleState.DELETED
        if operation is GemOperation.DELETE
        else EntityRecordLifecycleState.ACTIVE
    )
    return WorkOrder.create(
        work_order_id=existing_id,
        external_work_order_id=external_work_order_id,
        service_point_id=sp_id,
        work_type=work_type,
        status=status,
        priority=parse_work_order_priority(fields.get("priority")),
        created_at_utc=created_at,
        updated_at_utc=utc_updated,
        meter_serial=optional_non_empty_str(fields.get("meter_serial")),
        premise_id=optional_non_empty_str(fields.get("premise_id")),
        assigned_crew=optional_non_empty_str(fields.get("assigned_crew")),
        trace_id=trace_id,
        source_event_id=source_event_id,
        source_connection_id=connection_id,
        group_id=group_id,
        external_entity_id=external_entity_id,
        is_primary=is_primary,
        record_lifecycle_state=rec_state,
        completed_at_utc=completed_at,
        payload=fields,
    )
