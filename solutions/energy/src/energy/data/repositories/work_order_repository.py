"""Explicit SQLAlchemy Data Mapper repository for per-app canonical WorkOrder records."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime

from sqlalchemy import Select, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from database.interceptors import intercept_db_errors
from energy.data.repositories._order_lock_upsert import (
    fetch_by_pk_mapped,
    fetch_one_mapped,
    upsert_order_by_lock,
)
from energy.data.tables import WorkOrderRecord
from energy.domain.models import (
    ALLOWED_WORK_ORDER_TRANSITIONS,
    EntityRecordLifecycleState,
    WorkOrder,
    WorkOrderPriority,
    WorkOrderRepositoryPort,
    WorkOrderStatus,
)
from seedwork import ConflictError, DomainError, Result, require_aware_utc


def work_order_to_domain(record: WorkOrderRecord) -> WorkOrder:
    return WorkOrder(
        id=record.id,
        external_work_order_id=record.external_work_order_id,
        service_point_id=record.service_point_id,
        work_type=record.work_type,
        status=WorkOrderStatus(record.status),
        priority=WorkOrderPriority(record.priority),
        created_at_utc=record.created_at_utc,
        updated_at_utc=record.updated_at_utc,
        meter_serial=record.meter_serial,
        premise_id=record.premise_id,
        assigned_crew=record.assigned_crew,
        trace_id=record.trace_id,
        correlation_id=record.correlation_id,
        source_event_id=record.source_event_id,
        source_connection_id=record.source_connection_id,
        group_id=record.group_id,
        external_entity_id=record.external_entity_id,
        is_primary=record.is_primary,
        record_lifecycle_state=EntityRecordLifecycleState(record.record_lifecycle_state),
        payload=dict(record.payload_json),
        completed_at_utc=record.completed_at_utc,
    )


def work_order_to_record(order: WorkOrder) -> WorkOrderRecord:
    return WorkOrderRecord(
        id=order.id,
        group_id=order.group_id,
        external_entity_id=order.external_entity_id,
        is_primary=order.is_primary,
        record_lifecycle_state=order.record_lifecycle_state.value,
        external_work_order_id=order.external_work_order_id,
        service_point_id=order.service_point_id,
        work_type=order.work_type,
        status=order.status.value,
        priority=int(order.priority),
        meter_serial=order.meter_serial,
        premise_id=order.premise_id,
        assigned_crew=order.assigned_crew,
        trace_id=order.trace_id,
        correlation_id=order.correlation_id,
        source_event_id=order.source_event_id,
        source_connection_id=order.source_connection_id,
        payload_json=dict(order.payload),
        created_at_utc=order.created_at_utc,
        completed_at_utc=order.completed_at_utc,
        updated_at_utc=order.updated_at_utc,
    )


def _build_lock_stmt(order: WorkOrder) -> Select[WorkOrderRecord]:
    if order.source_connection_id and order.external_entity_id:
        return (
            select(WorkOrderRecord)
            .where(
                WorkOrderRecord.source_connection_id == order.source_connection_id,
                WorkOrderRecord.external_entity_id == order.external_entity_id,
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    return (
        select(WorkOrderRecord)
        .where(
            WorkOrderRecord.external_work_order_id == order.external_work_order_id,
            WorkOrderRecord.is_primary.is_(True),
            WorkOrderRecord.record_lifecycle_state == EntityRecordLifecycleState.ACTIVE.value,
        )
        .with_for_update()
        .execution_options(populate_existing=True)
    )


def validate_work_order_upsert(existing: WorkOrderRecord, order: WorkOrder) -> DomainError | None:
    if order.updated_at_utc < existing.updated_at_utc:
        return ConflictError(
            code="STALE_ORDER_UPDATE",
            message=(
                f"Incoming WorkOrder '{order.external_work_order_id}' updated_at_utc "
                f"({order.updated_at_utc.isoformat()}) precedes persisted state "
                f"({existing.updated_at_utc.isoformat()})."
            ),
            remediation_hint="Discard stale out-of-order field system webhook updates.",
        )
    current_status = WorkOrderStatus(existing.status)
    if (
        order.status is not current_status
        and order.status not in ALLOWED_WORK_ORDER_TRANSITIONS[current_status]
    ):
        return ConflictError(
            code="INVALID_WORK_ORDER_TRANSITION",
            message=(
                f"Cannot regress persisted WorkOrder '{order.external_work_order_id}' "
                f"from {current_status.value} to {order.status.value}."
            ),
            remediation_hint="Terminal WorkOrder statuses (COMPLETED/CANCELLED) cannot regress.",
        )
    return None


def apply_work_order_update(existing: WorkOrderRecord, order: WorkOrder) -> None:
    existing.external_work_order_id = order.external_work_order_id
    existing.service_point_id = order.service_point_id
    existing.work_type = order.work_type
    existing.status = order.status.value
    existing.priority = int(order.priority)
    existing.meter_serial = order.meter_serial
    existing.premise_id = order.premise_id
    existing.assigned_crew = order.assigned_crew
    existing.trace_id = order.trace_id
    existing.correlation_id = order.correlation_id
    existing.source_event_id = order.source_event_id
    if order.source_connection_id is not None:
        existing.source_connection_id = order.source_connection_id
    if order.group_id is not None:
        existing.group_id = order.group_id
    if order.external_entity_id is not None:
        existing.external_entity_id = order.external_entity_id
    existing.is_primary = order.is_primary
    existing.record_lifecycle_state = order.record_lifecycle_state.value
    existing.payload_json = dict(order.payload)
    existing.completed_at_utc = order.completed_at_utc
    existing.updated_at_utc = order.updated_at_utc


class SqlAlchemyWorkOrderRepository(WorkOrderRepositoryPort):
    """PostgreSQL repository for authoritative per-app canonical WorkOrder records."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, work_order_id: str) -> WorkOrder | None:
        return await fetch_by_pk_mapped(
            self._session, WorkOrderRecord, work_order_id, work_order_to_domain
        )

    async def get_by_external_id(self, external_work_order_id: str) -> WorkOrder | None:
        stmt = (
            select(WorkOrderRecord)
            .where(
                WorkOrderRecord.external_work_order_id == external_work_order_id.strip(),
                WorkOrderRecord.record_lifecycle_state == EntityRecordLifecycleState.ACTIVE.value,
            )
            .order_by(
                WorkOrderRecord.is_primary.desc(),
                WorkOrderRecord.updated_at_utc.desc(),
            )
            .limit(1)
        )
        return await fetch_one_mapped(self._session, stmt, work_order_to_domain)

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> WorkOrder | None:
        stmt = select(WorkOrderRecord).where(
            WorkOrderRecord.source_connection_id == connection_id.strip(),
            WorkOrderRecord.external_entity_id == external_entity_id.strip(),
        )
        return await fetch_one_mapped(self._session, stmt, work_order_to_domain)

    async def list_by_group(self, group_id: str) -> Sequence[WorkOrder]:
        stmt = (
            select(WorkOrderRecord)
            .where(WorkOrderRecord.group_id == group_id.strip())
            .order_by(
                WorkOrderRecord.is_primary.desc(),
                WorkOrderRecord.source_connection_id.asc(),
            )
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return [work_order_to_domain(row) for row in rows]

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[WorkOrder]:
        clamped = max(1, min(limit, 1000))
        stmt = select(WorkOrderRecord).where(
            WorkOrderRecord.is_primary.is_(True),
            WorkOrderRecord.record_lifecycle_state == EntityRecordLifecycleState.ACTIVE.value,
        )
        if after_id and after_id.strip():
            stmt = stmt.where(WorkOrderRecord.id > after_id.strip())
        stmt = stmt.order_by(WorkOrderRecord.id.asc()).limit(clamped)
        rows = (await self._session.execute(stmt)).scalars().all()
        return [work_order_to_domain(row) for row in rows]

    async def upsert(self, order: WorkOrder) -> Result[WorkOrder, DomainError]:
        return await upsert_order_by_lock(
            session=self._session,
            lock_stmt=_build_lock_stmt(order),
            new_record_fn=lambda: work_order_to_record(order),
            validate_fn=lambda existing: validate_work_order_upsert(existing, order),
            apply_fn=lambda existing: apply_work_order_update(existing, order),
            mapper=work_order_to_domain,
            entity_label="WorkOrder",
            entity_id=order.id,
            source_event_id=order.source_event_id,
            source_connection_id=order.source_connection_id,
            conflict_code="WORK_ORDER_CONFLICT",
        )

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        ts_err = require_aware_utc(updated_at_utc, "updated_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_ts = updated_at_utc.astimezone(UTC)
        stmt = (
            update(WorkOrderRecord)
            .where(WorkOrderRecord.group_id == group_id.strip())
            .values(
                record_lifecycle_state=EntityRecordLifecycleState.DELETED.value,
                status=WorkOrderStatus.CANCELLED.value,
                completed_at_utc=None,
                updated_at_utc=utc_ts,
            )
            .returning(WorkOrderRecord.id)
        )
        async with self._session.begin_nested(), intercept_db_errors():
            updated_ids = (await self._session.scalars(stmt)).all()
        return Result.ok(len(updated_ids))

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        ts_err = require_aware_utc(updated_at_utc, "updated_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_ts = updated_at_utc.astimezone(UTC)
        stmt = (
            update(WorkOrderRecord)
            .where(WorkOrderRecord.group_id == from_group_id.strip())
            .values(
                group_id=to_group_id.strip(),
                is_primary=False,
                updated_at_utc=utc_ts,
            )
            .returning(WorkOrderRecord.id)
        )
        async with self._session.begin_nested(), intercept_db_errors():
            updated_ids = (await self._session.scalars(stmt)).all()
        return Result.ok(len(updated_ids))


__all__ = [
    "SqlAlchemyWorkOrderRepository",
    "apply_work_order_update",
    "validate_work_order_upsert",
    "work_order_to_domain",
    "work_order_to_record",
]
