"""Pure Energy Field Service WorkOrder domain model and co-located enumerations."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from enum import IntEnum, StrEnum

from energy.domain.models.entities import EntityRecordLifecycleState
from energy.domain.models.ids import EnergyIdPrefix
from seedwork import (
    ConflictError,
    DomainError,
    JsonDict,
    JsonValue,
    Result,
    ValidationError,
    generate_id,
    optional_non_empty_str,
    require_aware_utc,
)


class WorkOrderStatus(StrEnum):
    """Lifecycle status of a canonical field service WorkOrder."""

    OPEN = "OPEN"
    ASSIGNED = "ASSIGNED"
    IN_PROGRESS = "IN_PROGRESS"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class WorkOrderPriority(IntEnum):
    """Standard utility field work-order urgency scale (1=Emergency .. 5=Routine)."""

    EMERGENCY = 1
    URGENT = 2
    NORMAL = 3
    LOW = 4
    ROUTINE = 5


ALLOWED_WORK_ORDER_TRANSITIONS: Mapping[WorkOrderStatus, frozenset[WorkOrderStatus]] = {
    WorkOrderStatus.OPEN: frozenset(
        {
            WorkOrderStatus.ASSIGNED,
            WorkOrderStatus.IN_PROGRESS,
            WorkOrderStatus.COMPLETED,
            WorkOrderStatus.FAILED,
            WorkOrderStatus.CANCELLED,
        }
    ),
    WorkOrderStatus.ASSIGNED: frozenset(
        {
            WorkOrderStatus.IN_PROGRESS,
            WorkOrderStatus.COMPLETED,
            WorkOrderStatus.FAILED,
            WorkOrderStatus.CANCELLED,
        }
    ),
    WorkOrderStatus.IN_PROGRESS: frozenset(
        {
            WorkOrderStatus.COMPLETED,
            WorkOrderStatus.FAILED,
            WorkOrderStatus.CANCELLED,
        }
    ),
    WorkOrderStatus.FAILED: frozenset(
        {
            WorkOrderStatus.OPEN,
            WorkOrderStatus.ASSIGNED,
            WorkOrderStatus.IN_PROGRESS,
            WorkOrderStatus.COMPLETED,
            WorkOrderStatus.CANCELLED,
        }
    ),
    WorkOrderStatus.COMPLETED: frozenset(),
    WorkOrderStatus.CANCELLED: frozenset(),
}
TERMINAL_WORK_ORDER_STATUSES: frozenset[WorkOrderStatus] = frozenset(
    {WorkOrderStatus.COMPLETED, WorkOrderStatus.CANCELLED}
)


@dataclass(frozen=True)
class WorkOrder:
    """Authoritative canonical field service work order (CIS/ERP <-> IBM Maximo / SAP PM)."""

    id: str
    external_work_order_id: str
    service_point_id: str
    work_type: str
    status: WorkOrderStatus
    priority: WorkOrderPriority
    created_at_utc: datetime
    updated_at_utc: datetime
    meter_serial: str | None = None
    premise_id: str | None = None
    assigned_crew: str | None = None
    trace_id: str | None = None
    correlation_id: str | None = None
    source_event_id: str | None = None
    source_connection_id: str | None = None
    group_id: str | None = None
    external_entity_id: str | None = None
    is_primary: bool = True
    record_lifecycle_state: EntityRecordLifecycleState = EntityRecordLifecycleState.ACTIVE
    completed_at_utc: datetime | None = None
    payload: JsonDict = field(default_factory=dict)

    @classmethod
    def create(
        cls,
        *,
        external_work_order_id: str,
        service_point_id: str,
        work_type: str,
        created_at_utc: datetime,
        status: WorkOrderStatus = WorkOrderStatus.OPEN,
        priority: WorkOrderPriority | int = WorkOrderPriority.NORMAL,
        updated_at_utc: datetime | None = None,
        meter_serial: str | None = None,
        premise_id: str | None = None,
        assigned_crew: str | None = None,
        trace_id: str | None = None,
        correlation_id: str | None = None,
        source_event_id: str | None = None,
        source_connection_id: str | None = None,
        group_id: str | None = None,
        external_entity_id: str | None = None,
        is_primary: bool = True,
        record_lifecycle_state: EntityRecordLifecycleState = EntityRecordLifecycleState.ACTIVE,
        completed_at_utc: datetime | None = None,
        payload: JsonDict | None = None,
        work_order_id: str | None = None,
    ) -> Result[WorkOrder, DomainError]:
        ext_id = external_work_order_id.strip()
        sp_id = service_point_id.strip()
        w_type = work_type.strip()
        if not ext_id or not sp_id or not w_type:
            return Result.fail(
                ValidationError(
                    code="INVALID_WORK_ORDER",
                    message="external_work_order_id, service_point_id, and work_type must be non-empty.",
                    remediation_hint="Provide non-blank identifiers and work_type.",
                )
            )
        if isinstance(priority, bool):
            return Result.fail(
                ValidationError(
                    code="INVALID_WORK_ORDER_PRIORITY",
                    message=f"WorkOrder priority must be 1..5 (got bool {priority!r}).",
                    remediation_hint="Use WorkOrderPriority (1=EMERGENCY .. 5=ROUTINE).",
                )
            )
        try:
            typed_priority = WorkOrderPriority(priority)
        except ValueError:
            return Result.fail(
                ValidationError(
                    code="INVALID_WORK_ORDER_PRIORITY",
                    message=f"WorkOrder priority must be between 1 and 5 (got {priority}).",
                    remediation_hint="Map vendor urgency to WorkOrderPriority (1=EMERGENCY .. 5=ROUTINE).",
                )
            )
        ts_err = require_aware_utc(created_at_utc, "created_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_created = created_at_utc.astimezone(UTC)

        utc_comp: datetime | None = None
        if completed_at_utc is not None:
            comp_err = require_aware_utc(completed_at_utc, "completed_at_utc")
            if comp_err is not None:
                return Result.fail(comp_err)
            utc_comp = completed_at_utc.astimezone(UTC)
            if utc_comp < utc_created:
                return Result.fail(
                    ValidationError(
                        code="INVALID_TIMESTAMP_ORDER",
                        message="completed_at_utc cannot precede created_at_utc.",
                        remediation_hint="Ensure completion timestamp is >= created_at_utc.",
                    )
                )

        if status is WorkOrderStatus.COMPLETED and utc_comp is None:
            return Result.fail(
                ValidationError(
                    code="INVALID_WORK_ORDER_COMPLETION_STATE",
                    message="WorkOrder with status COMPLETED requires completed_at_utc.",
                    remediation_hint="Pass completed_at_utc when constructing a COMPLETED WorkOrder.",
                )
            )
        if status is not WorkOrderStatus.COMPLETED and utc_comp is not None:
            return Result.fail(
                ValidationError(
                    code="INVALID_WORK_ORDER_COMPLETION_STATE",
                    message=(
                        f"WorkOrder with non-COMPLETED status '{status.value}' cannot set completed_at_utc."
                    ),
                    remediation_hint="Omit completed_at_utc until the WorkOrder reaches COMPLETED.",
                )
            )

        utc_upd = utc_comp if utc_comp is not None else utc_created
        if updated_at_utc is not None:
            upd_err = require_aware_utc(updated_at_utc, "updated_at_utc")
            if upd_err is not None:
                return Result.fail(upd_err)
            utc_upd = updated_at_utc.astimezone(UTC)
            if utc_upd < utc_created or (utc_comp is not None and utc_upd < utc_comp):
                return Result.fail(
                    ValidationError(
                        code="INVALID_TIMESTAMP_ORDER",
                        message="updated_at_utc cannot precede created_at_utc or completed_at_utc.",
                        remediation_hint="Provide monotonic UTC timestamps on WorkOrder.",
                    )
                )

        return Result.ok(
            cls(
                id=work_order_id or generate_id(EnergyIdPrefix.WORK_ORDER),
                external_work_order_id=ext_id,
                service_point_id=sp_id,
                work_type=w_type,
                status=status,
                priority=typed_priority,
                created_at_utc=utc_created,
                updated_at_utc=utc_upd,
                meter_serial=optional_non_empty_str(meter_serial),
                premise_id=optional_non_empty_str(premise_id),
                assigned_crew=optional_non_empty_str(assigned_crew),
                trace_id=optional_non_empty_str(trace_id),
                correlation_id=optional_non_empty_str(correlation_id),
                source_event_id=optional_non_empty_str(source_event_id),
                source_connection_id=optional_non_empty_str(source_connection_id),
                group_id=optional_non_empty_str(group_id),
                external_entity_id=optional_non_empty_str(external_entity_id),
                is_primary=is_primary,
                record_lifecycle_state=record_lifecycle_state,
                completed_at_utc=utc_comp,
                payload=dict(payload or {}),
            )
        )

    def can_transition_to(self, target: WorkOrderStatus) -> bool:
        return target in ALLOWED_WORK_ORDER_TRANSITIONS[self.status]

    def _transition(
        self,
        *,
        target: WorkOrderStatus,
        updated_at_utc: datetime,
        assigned_crew: str | None = None,
        completed_at_utc: datetime | None = None,
    ) -> Result[WorkOrder, DomainError]:
        if not self.can_transition_to(target):
            return Result.fail(
                ConflictError(
                    code="INVALID_WORK_ORDER_TRANSITION",
                    message=(
                        f"Cannot transition WorkOrder '{self.id}' from "
                        f"{self.status.value} to {target.value}."
                    ),
                    remediation_hint="Respect the WorkOrder lifecycle state machine; terminal states cannot regress.",
                )
            )
        ts_err = require_aware_utc(updated_at_utc, "updated_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_upd = updated_at_utc.astimezone(UTC)
        if utc_upd < self.updated_at_utc:
            return Result.fail(
                ValidationError(
                    code="INVALID_TIMESTAMP_ORDER",
                    message="updated_at_utc cannot precede current WorkOrder.updated_at_utc.",
                    remediation_hint="Ignore stale out-of-order updates or pass a newer UTC timestamp.",
                )
            )
        return Result.ok(
            replace(
                self,
                status=target,
                updated_at_utc=utc_upd,
                assigned_crew=assigned_crew if assigned_crew is not None else self.assigned_crew,
                completed_at_utc=completed_at_utc,
            )
        )

    def assign_crew(
        self, *, assigned_crew: str, updated_at_utc: datetime
    ) -> Result[WorkOrder, DomainError]:
        cleaned_crew = assigned_crew.strip()
        if not cleaned_crew:
            return Result.fail(
                ValidationError(
                    code="INVALID_CREW_ASSIGNMENT",
                    message="assigned_crew must be non-empty.",
                    remediation_hint="Provide a non-blank crew identifier when assigning a WorkOrder.",
                )
            )
        return self._transition(
            target=WorkOrderStatus.ASSIGNED,
            updated_at_utc=updated_at_utc,
            assigned_crew=cleaned_crew,
        )

    def mark_in_progress(self, *, updated_at_utc: datetime) -> Result[WorkOrder, DomainError]:
        return self._transition(target=WorkOrderStatus.IN_PROGRESS, updated_at_utc=updated_at_utc)

    def mark_completed(self, *, completed_at_utc: datetime) -> Result[WorkOrder, DomainError]:
        ts_err = require_aware_utc(completed_at_utc, "completed_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_comp = completed_at_utc.astimezone(UTC)
        return self._transition(
            target=WorkOrderStatus.COMPLETED,
            updated_at_utc=utc_comp,
            completed_at_utc=utc_comp,
        )

    def mark_failed(self, *, updated_at_utc: datetime) -> Result[WorkOrder, DomainError]:
        return self._transition(target=WorkOrderStatus.FAILED, updated_at_utc=updated_at_utc)

    def mark_cancelled(self, *, updated_at_utc: datetime) -> Result[WorkOrder, DomainError]:
        return self._transition(target=WorkOrderStatus.CANCELLED, updated_at_utc=updated_at_utc)

    def to_sync_field_map(self) -> dict[str, JsonValue]:
        """Return normalized canonical fields used for route-projected hashing and 2-way diffing."""
        return {
            "external_work_order_id": self.external_work_order_id,
            "service_point_id": self.service_point_id,
            "work_type": self.work_type,
            "status": self.status.value,
            "priority": int(self.priority),
            "meter_serial": self.meter_serial,
            "premise_id": self.premise_id,
            "assigned_crew": self.assigned_crew,
            "completed_at_utc": (
                self.completed_at_utc.isoformat() if self.completed_at_utc is not None else None
            ),
        }
