"""IEC 61968 CIM Consumer, Premise, and ServicePoint point-lookup read queries."""

from __future__ import annotations

from sqlalchemy import case, or_, select

from energy.data.repositories.consumer_repository import consumer_to_domain
from energy.data.repositories.ops_read._common import _OpsReadBase
from energy.data.repositories.premise_repository import premise_to_domain
from energy.data.repositories.service_point_repository import service_point_to_domain
from energy.data.tables import ConsumerRecord, PremiseRecord, ServicePointRecord
from energy.domain.models import (
    Consumer,
    EntityRecordLifecycleState,
    Premise,
    ServicePoint,
)


class _OpsCimLocationsMixin(_OpsReadBase):
    """Read-only point-lookup queries for Consumer, Premise, and ServicePoint master data."""

    async def get_consumer_by_id_or_account(self, identifier: str) -> Consumer | None:
        clean = identifier.strip()
        if not clean:
            return None
        stmt = (
            select(ConsumerRecord)
            .where(
                or_(
                    ConsumerRecord.id == clean,
                    ConsumerRecord.account_number == clean,
                )
            )
            .order_by(
                case((ConsumerRecord.id == clean, 1), else_=0).desc(),
                case(
                    (
                        ConsumerRecord.record_lifecycle_state
                        == EntityRecordLifecycleState.ACTIVE.value,
                        1,
                    ),
                    else_=0,
                ).desc(),
                ConsumerRecord.is_primary.desc(),
                ConsumerRecord.updated_at_utc.desc(),
            )
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else consumer_to_domain(row)

    async def get_premise_by_id_or_code(self, identifier: str) -> Premise | None:
        clean = identifier.strip()
        if not clean:
            return None
        stmt = (
            select(PremiseRecord)
            .where(
                or_(
                    PremiseRecord.id == clean,
                    PremiseRecord.premise_code == clean,
                )
            )
            .order_by(
                case((PremiseRecord.id == clean, 1), else_=0).desc(),
                case(
                    (
                        PremiseRecord.record_lifecycle_state
                        == EntityRecordLifecycleState.ACTIVE.value,
                        1,
                    ),
                    else_=0,
                ).desc(),
                PremiseRecord.is_primary.desc(),
                PremiseRecord.updated_at_utc.desc(),
            )
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else premise_to_domain(row)

    async def get_service_point_by_id_or_code(self, identifier: str) -> ServicePoint | None:
        clean = identifier.strip()
        if not clean:
            return None
        stmt = (
            select(ServicePointRecord)
            .where(
                or_(
                    ServicePointRecord.id == clean,
                    ServicePointRecord.service_point_code == clean,
                )
            )
            .order_by(
                case((ServicePointRecord.id == clean, 1), else_=0).desc(),
                case(
                    (
                        ServicePointRecord.record_lifecycle_state
                        == EntityRecordLifecycleState.ACTIVE.value,
                        1,
                    ),
                    else_=0,
                ).desc(),
                ServicePointRecord.is_primary.desc(),
                ServicePointRecord.updated_at_utc.desc(),
            )
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else service_point_to_domain(row)
