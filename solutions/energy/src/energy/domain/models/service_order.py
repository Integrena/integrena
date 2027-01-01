"""Pure Energy CIS ServiceOrder domain model and co-located enumerations."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from enum import StrEnum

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
    require_aware_utc,
)


class ServiceOrderType(StrEnum):
    """Utility CIS service order operations synchronized across CIS, MDM, ERP, and HES."""

    MOVE_IN = "MOVE_IN"
    MOVE_OUT = "MOVE_OUT"
    METER_INSTALL = "METER_INSTALL"
    METER_SWAP = "METER_SWAP"
    METER_RETIRE = "METER_RETIRE"
    REMOTE_CONNECT = "REMOTE_CONNECT"
    REMOTE_DISCONNECT = "REMOTE_DISCONNECT"


class ServiceOrderStatus(StrEnum):
    """Lifecycle status of a canonical utility ServiceOrder."""

    RECEIVED = "RECEIVED"
    VALIDATED = "VALIDATED"
    DISPATCHED = "DISPATCHED"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


ALLOWED_SERVICE_ORDER_TRANSITIONS: Mapping[ServiceOrderStatus, frozenset[ServiceOrderStatus]] = {
    ServiceOrderStatus.RECEIVED: frozenset(
        {
            ServiceOrderStatus.VALIDATED,
            ServiceOrderStatus.DISPATCHED,
            ServiceOrderStatus.COMPLETED,
            ServiceOrderStatus.FAILED,
            ServiceOrderStatus.CANCELLED,
        }
    ),
    ServiceOrderStatus.VALIDATED: frozenset(
        {
            ServiceOrderStatus.DISPATCHED,
            ServiceOrderStatus.COMPLETED,
            ServiceOrderStatus.FAILED,
            ServiceOrderStatus.CANCELLED,
        }
    ),
    ServiceOrderStatus.DISPATCHED: frozenset(
        {
            ServiceOrderStatus.COMPLETED,
            ServiceOrderStatus.FAILED,
            ServiceOrderStatus.CANCELLED,
        }
    ),
    ServiceOrderStatus.FAILED: frozenset(
        {
            ServiceOrderStatus.VALIDATED,
            ServiceOrderStatus.DISPATCHED,
            ServiceOrderStatus.COMPLETED,
            ServiceOrderStatus.CANCELLED,
        }
    ),
    ServiceOrderStatus.COMPLETED: frozenset(),
    ServiceOrderStatus.CANCELLED: frozenset(),
}
TERMINAL_SERVICE_ORDER_STATUSES: frozenset[ServiceOrderStatus] = frozenset(
    {ServiceOrderStatus.COMPLETED, ServiceOrderStatus.CANCELLED}
)


@dataclass(frozen=True)
class ServiceOrder:
    """Authoritative canonical CIS service order (Move-In, Move-Out, Meter Swap, Connect/Disconnect)."""

    id: str
    external_order_id: str
    service_point_id: str
    order_type: ServiceOrderType
    status: ServiceOrderStatus
    requested_at_utc: datetime
    updated_at_utc: datetime
    meter_serial: str | None = None
    premise_id: str | None = None
    scheduled_at_utc: datetime | None = None
    completed_at_utc: datetime | None = None
    trace_id: str | None = None
    correlation_id: str | None = None
    source_event_id: str | None = None
    source_connection_id: str | None = None
    group_id: str | None = None
    external_entity_id: str | None = None
    is_primary: bool = True
    record_lifecycle_state: EntityRecordLifecycleState = EntityRecordLifecycleState.ACTIVE
    payload: JsonDict = field(default_factory=dict)

    @classmethod
    def create(
        cls,
        *,
        external_order_id: str,
        service_point_id: str,
        order_type: ServiceOrderType,
        requested_at_utc: datetime,
        status: ServiceOrderStatus = ServiceOrderStatus.RECEIVED,
        updated_at_utc: datetime | None = None,
        meter_serial: str | None = None,
        premise_id: str | None = None,
        scheduled_at_utc: datetime | None = None,
        completed_at_utc: datetime | None = None,
        trace_id: str | None = None,
        correlation_id: str | None = None,
        source_event_id: str | None = None,
        source_connection_id: str | None = None,
        group_id: str | None = None,
        external_entity_id: str | None = None,
        is_primary: bool = True,
        record_lifecycle_state: EntityRecordLifecycleState = EntityRecordLifecycleState.ACTIVE,
        payload: JsonDict | None = None,
        service_order_id: str | None = None,
    ) -> Result[ServiceOrder, DomainError]:
        ext_id = external_order_id.strip()
        sp_id = service_point_id.strip()
        if not ext_id or not sp_id:
            return Result.fail(
                ValidationError(
                    code="INVALID_SERVICE_ORDER",
                    message="external_order_id and service_point_id must be non-empty.",
                    remediation_hint="Provide non-blank external_order_id and service_point_id.",
                )
            )
        ts_err = require_aware_utc(requested_at_utc, "requested_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_req = requested_at_utc.astimezone(UTC)

        if scheduled_at_utc is not None:
            sched_err = require_aware_utc(scheduled_at_utc, "scheduled_at_utc")
            if sched_err is not None:
                return Result.fail(sched_err)

        utc_comp: datetime | None = None
        if completed_at_utc is not None:
            comp_err = require_aware_utc(completed_at_utc, "completed_at_utc")
            if comp_err is not None:
                return Result.fail(comp_err)
            utc_comp = completed_at_utc.astimezone(UTC)
            if utc_comp < utc_req:
                return Result.fail(
                    ValidationError(
                        code="INVALID_TIMESTAMP_ORDER",
                        message="completed_at_utc cannot precede requested_at_utc.",
                        remediation_hint="Ensure completion timestamp is >= requested_at_utc.",
                    )
                )

        if status is ServiceOrderStatus.COMPLETED and utc_comp is None:
            return Result.fail(
                ValidationError(
                    code="INVALID_SERVICE_ORDER_COMPLETION_STATE",
                    message="ServiceOrder with status COMPLETED requires completed_at_utc.",
                    remediation_hint="Pass completed_at_utc when constructing a COMPLETED ServiceOrder.",
                )
            )
        if status is not ServiceOrderStatus.COMPLETED and utc_comp is not None:
            return Result.fail(
                ValidationError(
                    code="INVALID_SERVICE_ORDER_COMPLETION_STATE",
                    message=(
                        f"ServiceOrder with non-COMPLETED status '{status.value}' cannot set completed_at_utc."
                    ),
                    remediation_hint="Omit completed_at_utc until the ServiceOrder reaches COMPLETED.",
                )
            )

        utc_upd = utc_comp if utc_comp is not None else utc_req
        if updated_at_utc is not None:
            upd_err = require_aware_utc(updated_at_utc, "updated_at_utc")
            if upd_err is not None:
                return Result.fail(upd_err)
            utc_upd = updated_at_utc.astimezone(UTC)
            if utc_upd < utc_req or (utc_comp is not None and utc_upd < utc_comp):
                return Result.fail(
                    ValidationError(
                        code="INVALID_TIMESTAMP_ORDER",
                        message="updated_at_utc cannot precede requested_at_utc or completed_at_utc.",
                        remediation_hint="Provide monotonic UTC timestamps on ServiceOrder.",
                    )
                )

        return Result.ok(
            cls(
                id=service_order_id or generate_id(EnergyIdPrefix.SERVICE_ORDER),
                external_order_id=ext_id,
                service_point_id=sp_id,
                order_type=order_type,
                status=status,
                requested_at_utc=utc_req,
                updated_at_utc=utc_upd,
                meter_serial=(
                    meter_serial.strip() if meter_serial and meter_serial.strip() else None
                ),
                premise_id=premise_id.strip() if premise_id and premise_id.strip() else None,
                scheduled_at_utc=(
                    scheduled_at_utc.astimezone(UTC) if scheduled_at_utc is not None else None
                ),
                completed_at_utc=utc_comp,
                trace_id=(trace_id.strip() if trace_id and trace_id.strip() else None),
                correlation_id=(
                    correlation_id.strip() if correlation_id and correlation_id.strip() else None
                ),
                source_event_id=(
                    source_event_id.strip() if source_event_id and source_event_id.strip() else None
                ),
                source_connection_id=(
                    source_connection_id.strip()
                    if source_connection_id and source_connection_id.strip()
                    else None
                ),
                group_id=group_id.strip() if group_id and group_id.strip() else None,
                external_entity_id=(
                    external_entity_id.strip()
                    if external_entity_id and external_entity_id.strip()
                    else None
                ),
                is_primary=is_primary,
                record_lifecycle_state=record_lifecycle_state,
                payload=dict(payload or {}),
            )
        )

    def can_transition_to(self, target: ServiceOrderStatus) -> bool:
        return target in ALLOWED_SERVICE_ORDER_TRANSITIONS[self.status]

    def _transition(
        self,
        *,
        target: ServiceOrderStatus,
        updated_at_utc: datetime,
        completed_at_utc: datetime | None = None,
    ) -> Result[ServiceOrder, DomainError]:
        if not self.can_transition_to(target):
            return Result.fail(
                ConflictError(
                    code="INVALID_SERVICE_ORDER_TRANSITION",
                    message=(
                        f"Cannot transition ServiceOrder '{self.id}' from "
                        f"{self.status.value} to {target.value}."
                    ),
                    remediation_hint="Respect the ServiceOrder lifecycle state machine; terminal states cannot regress.",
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
                    message="updated_at_utc cannot precede current ServiceOrder.updated_at_utc.",
                    remediation_hint="Ignore stale out-of-order updates or pass a newer UTC timestamp.",
                )
            )
        return Result.ok(
            replace(
                self,
                status=target,
                updated_at_utc=utc_upd,
                completed_at_utc=completed_at_utc,
            )
        )

    def mark_validated(self, *, updated_at_utc: datetime) -> Result[ServiceOrder, DomainError]:
        return self._transition(target=ServiceOrderStatus.VALIDATED, updated_at_utc=updated_at_utc)

    def mark_dispatched(self, *, updated_at_utc: datetime) -> Result[ServiceOrder, DomainError]:
        return self._transition(target=ServiceOrderStatus.DISPATCHED, updated_at_utc=updated_at_utc)

    def mark_completed(self, *, completed_at_utc: datetime) -> Result[ServiceOrder, DomainError]:
        ts_err = require_aware_utc(completed_at_utc, "completed_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_comp = completed_at_utc.astimezone(UTC)
        return self._transition(
            target=ServiceOrderStatus.COMPLETED,
            updated_at_utc=utc_comp,
            completed_at_utc=utc_comp,
        )

    def mark_failed(self, *, updated_at_utc: datetime) -> Result[ServiceOrder, DomainError]:
        return self._transition(target=ServiceOrderStatus.FAILED, updated_at_utc=updated_at_utc)

    def mark_cancelled(self, *, updated_at_utc: datetime) -> Result[ServiceOrder, DomainError]:
        return self._transition(target=ServiceOrderStatus.CANCELLED, updated_at_utc=updated_at_utc)

    def to_sync_field_map(self) -> dict[str, JsonValue]:
        """Return normalized canonical fields used for route-projected hashing and 2-way diffing."""
        return {
            "external_order_id": self.external_order_id,
            "service_point_id": self.service_point_id,
            "order_type": self.order_type.value,
            "status": self.status.value,
            "meter_serial": self.meter_serial,
            "premise_id": self.premise_id,
            "scheduled_at_utc": (
                self.scheduled_at_utc.isoformat() if self.scheduled_at_utc is not None else None
            ),
            "completed_at_utc": (
                self.completed_at_utc.isoformat() if self.completed_at_utc is not None else None
            ),
        }
