"""ServiceOrder and WorkOrder point-lookup and lineage read queries."""

from __future__ import annotations

from sqlalchemy import desc, or_, select

from energy.data.repositories.ops_read._common import _OpsReadBase, validate_pagination
from energy.data.repositories.service_order_repository import service_order_to_domain
from energy.data.repositories.work_order_repository import work_order_to_domain
from energy.data.tables import ServiceOrderRecord, WorkOrderRecord
from energy.domain.models import (
    ServiceOrder,
    WorkOrder,
)


class _OpsOrdersMixin(_OpsReadBase):
    """Read-only lookup and lineage queries for canonical ServiceOrder and WorkOrder records."""

    async def find_service_orders_matching(
        self, query: str, *, limit: int = 25
    ) -> tuple[ServiceOrder, ...]:
        safe_limit, _ = validate_pagination(limit, 0)
        clean = query.strip()
        if not clean:
            return ()
        stmt = (
            select(ServiceOrderRecord)
            .where(
                or_(
                    ServiceOrderRecord.id == clean,
                    ServiceOrderRecord.external_order_id == clean,
                    ServiceOrderRecord.service_point_id == clean,
                    ServiceOrderRecord.meter_serial == clean,
                    ServiceOrderRecord.trace_id == clean,
                    ServiceOrderRecord.correlation_id == clean,
                )
            )
            .order_by(desc(ServiceOrderRecord.requested_at_utc))
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(service_order_to_domain(r) for r in rows)

    async def find_work_orders_matching(
        self, query: str, *, limit: int = 25
    ) -> tuple[WorkOrder, ...]:
        safe_limit, _ = validate_pagination(limit, 0)
        clean = query.strip()
        if not clean:
            return ()
        stmt = (
            select(WorkOrderRecord)
            .where(
                or_(
                    WorkOrderRecord.id == clean,
                    WorkOrderRecord.external_work_order_id == clean,
                    WorkOrderRecord.service_point_id == clean,
                    WorkOrderRecord.meter_serial == clean,
                    WorkOrderRecord.trace_id == clean,
                    WorkOrderRecord.correlation_id == clean,
                )
            )
            .order_by(desc(WorkOrderRecord.created_at_utc))
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(work_order_to_domain(r) for r in rows)

    async def get_service_order_by_id_or_external(self, identifier: str) -> ServiceOrder | None:
        clean = identifier.strip()
        if not clean:
            return None
        stmt = (
            select(ServiceOrderRecord)
            .where(
                or_(
                    ServiceOrderRecord.id == clean,
                    ServiceOrderRecord.external_order_id == clean,
                )
            )
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else service_order_to_domain(row)

    async def get_work_order_by_id_or_external(self, identifier: str) -> WorkOrder | None:
        clean = identifier.strip()
        if not clean:
            return None
        stmt = (
            select(WorkOrderRecord)
            .where(
                or_(
                    WorkOrderRecord.id == clean,
                    WorkOrderRecord.external_work_order_id == clean,
                )
            )
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else work_order_to_domain(row)
