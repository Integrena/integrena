"""Explicit SQLAlchemy Data Mapper repository for per-app canonical ServiceOrder records."""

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
from energy.data.tables import ServiceOrderRecord
from energy.domain.models import (
    ALLOWED_SERVICE_ORDER_TRANSITIONS,
    EntityRecordLifecycleState,
    ServiceOrder,
    ServiceOrderRepositoryPort,
    ServiceOrderStatus,
    ServiceOrderType,
)
from seedwork import ConflictError, DomainError, Result, require_aware_utc


def service_order_to_domain(record: ServiceOrderRecord) -> ServiceOrder:
    return ServiceOrder(
        id=record.id,
        external_order_id=record.external_order_id,
        service_point_id=record.service_point_id,
        order_type=ServiceOrderType(record.order_type),
        status=ServiceOrderStatus(record.status),
        requested_at_utc=record.requested_at_utc,
        updated_at_utc=record.updated_at_utc,
        meter_serial=record.meter_serial,
        premise_id=record.premise_id,
        trace_id=record.trace_id,
        correlation_id=record.correlation_id,
        source_event_id=record.source_event_id,
        source_connection_id=record.source_connection_id,
        group_id=record.group_id,
        external_entity_id=record.external_entity_id,
        is_primary=record.is_primary,
        record_lifecycle_state=EntityRecordLifecycleState(record.record_lifecycle_state),
        payload=dict(record.payload_json),
        scheduled_at_utc=record.scheduled_at_utc,
        completed_at_utc=record.completed_at_utc,
    )


def service_order_to_record(order: ServiceOrder) -> ServiceOrderRecord:
    return ServiceOrderRecord(
        id=order.id,
        group_id=order.group_id,
        external_entity_id=order.external_entity_id,
        is_primary=order.is_primary,
        record_lifecycle_state=order.record_lifecycle_state.value,
        external_order_id=order.external_order_id,
        service_point_id=order.service_point_id,
        order_type=order.order_type.value,
        status=order.status.value,
        meter_serial=order.meter_serial,
        premise_id=order.premise_id,
        trace_id=order.trace_id,
        correlation_id=order.correlation_id,
        source_event_id=order.source_event_id,
        source_connection_id=order.source_connection_id,
        payload_json=dict(order.payload),
        requested_at_utc=order.requested_at_utc,
        scheduled_at_utc=order.scheduled_at_utc,
        completed_at_utc=order.completed_at_utc,
        updated_at_utc=order.updated_at_utc,
    )


def _build_lock_stmt(order: ServiceOrder) -> Select[ServiceOrderRecord]:
    if order.source_connection_id and order.external_entity_id:
        return (
            select(ServiceOrderRecord)
            .where(
                ServiceOrderRecord.source_connection_id == order.source_connection_id,
                ServiceOrderRecord.external_entity_id == order.external_entity_id,
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    return (
        select(ServiceOrderRecord)
        .where(
            ServiceOrderRecord.external_order_id == order.external_order_id,
            ServiceOrderRecord.is_primary.is_(True),
            ServiceOrderRecord.record_lifecycle_state == EntityRecordLifecycleState.ACTIVE.value,
        )
        .with_for_update()
        .execution_options(populate_existing=True)
    )


def validate_service_order_upsert(
    existing: ServiceOrderRecord, order: ServiceOrder
) -> DomainError | None:
    if order.updated_at_utc < existing.updated_at_utc:
        return ConflictError(
            code="STALE_ORDER_UPDATE",
            message=(
                f"Incoming ServiceOrder '{order.external_order_id}' updated_at_utc "
                f"({order.updated_at_utc.isoformat()}) precedes persisted state "
                f"({existing.updated_at_utc.isoformat()})."
            ),
            remediation_hint="Discard stale out-of-order CIS webhook updates.",
        )
    current_status = ServiceOrderStatus(existing.status)
    if (
        order.status is not current_status
        and order.status not in ALLOWED_SERVICE_ORDER_TRANSITIONS[current_status]
    ):
        return ConflictError(
            code="INVALID_SERVICE_ORDER_TRANSITION",
            message=(
                f"Cannot regress persisted ServiceOrder '{order.external_order_id}' "
                f"from {current_status.value} to {order.status.value}."
            ),
            remediation_hint="Terminal ServiceOrder statuses (COMPLETED/CANCELLED) cannot regress.",
        )
    return None


def apply_service_order_update(existing: ServiceOrderRecord, order: ServiceOrder) -> None:
    existing.external_order_id = order.external_order_id
    existing.service_point_id = order.service_point_id
    existing.order_type = order.order_type.value
    existing.status = order.status.value
    existing.meter_serial = order.meter_serial
    existing.premise_id = order.premise_id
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
    existing.scheduled_at_utc = order.scheduled_at_utc
    existing.completed_at_utc = order.completed_at_utc
    existing.updated_at_utc = order.updated_at_utc


class SqlAlchemyServiceOrderRepository(ServiceOrderRepositoryPort):
    """PostgreSQL repository for authoritative per-app canonical ServiceOrder records."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, order_id: str) -> ServiceOrder | None:
        return await fetch_by_pk_mapped(
            self._session, ServiceOrderRecord, order_id, service_order_to_domain
        )

    async def get_by_external_id(self, external_order_id: str) -> ServiceOrder | None:
        stmt = (
            select(ServiceOrderRecord)
            .where(
                ServiceOrderRecord.external_order_id == external_order_id.strip(),
                ServiceOrderRecord.record_lifecycle_state
                == EntityRecordLifecycleState.ACTIVE.value,
            )
            .order_by(
                ServiceOrderRecord.is_primary.desc(),
                ServiceOrderRecord.updated_at_utc.desc(),
            )
            .limit(1)
        )
        return await fetch_one_mapped(self._session, stmt, service_order_to_domain)

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> ServiceOrder | None:
        stmt = select(ServiceOrderRecord).where(
            ServiceOrderRecord.source_connection_id == connection_id.strip(),
            ServiceOrderRecord.external_entity_id == external_entity_id.strip(),
        )
        return await fetch_one_mapped(self._session, stmt, service_order_to_domain)

    async def list_by_group(self, group_id: str) -> Sequence[ServiceOrder]:
        stmt = (
            select(ServiceOrderRecord)
            .where(ServiceOrderRecord.group_id == group_id.strip())
            .order_by(
                ServiceOrderRecord.is_primary.desc(),
                ServiceOrderRecord.source_connection_id.asc(),
            )
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return [service_order_to_domain(row) for row in rows]

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[ServiceOrder]:
        clamped = max(1, min(limit, 1000))
        stmt = select(ServiceOrderRecord).where(
            ServiceOrderRecord.is_primary.is_(True),
            ServiceOrderRecord.record_lifecycle_state == EntityRecordLifecycleState.ACTIVE.value,
        )
        if after_id and after_id.strip():
            stmt = stmt.where(ServiceOrderRecord.id > after_id.strip())
        stmt = stmt.order_by(ServiceOrderRecord.id.asc()).limit(clamped)
        rows = (await self._session.execute(stmt)).scalars().all()
        return [service_order_to_domain(row) for row in rows]

    async def upsert(self, order: ServiceOrder) -> Result[ServiceOrder, DomainError]:
        return await upsert_order_by_lock(
            session=self._session,
            lock_stmt=_build_lock_stmt(order),
            new_record_fn=lambda: service_order_to_record(order),
            validate_fn=lambda existing: validate_service_order_upsert(existing, order),
            apply_fn=lambda existing: apply_service_order_update(existing, order),
            mapper=service_order_to_domain,
            entity_label="ServiceOrder",
            entity_id=order.id,
            source_event_id=order.source_event_id,
            source_connection_id=order.source_connection_id,
            conflict_code="SERVICE_ORDER_CONFLICT",
        )

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        ts_err = require_aware_utc(updated_at_utc, "updated_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_ts = updated_at_utc.astimezone(UTC)
        stmt = (
            update(ServiceOrderRecord)
            .where(ServiceOrderRecord.group_id == group_id.strip())
            .values(
                record_lifecycle_state=EntityRecordLifecycleState.DELETED.value,
                status=ServiceOrderStatus.CANCELLED.value,
                completed_at_utc=None,
                updated_at_utc=utc_ts,
            )
            .returning(ServiceOrderRecord.id)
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
            update(ServiceOrderRecord)
            .where(ServiceOrderRecord.group_id == from_group_id.strip())
            .values(
                group_id=to_group_id.strip(),
                is_primary=False,
                updated_at_utc=utc_ts,
            )
            .returning(ServiceOrderRecord.id)
        )
        async with self._session.begin_nested(), intercept_db_errors():
            updated_ids = (await self._session.scalars(stmt)).all()
        return Result.ok(len(updated_ids))


__all__ = [
    "SqlAlchemyServiceOrderRepository",
    "apply_service_order_update",
    "service_order_to_domain",
    "service_order_to_record",
    "validate_service_order_upsert",
]
