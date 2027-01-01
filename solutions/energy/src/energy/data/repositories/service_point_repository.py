"""Explicit SQLAlchemy Data Mapper repository for per-app canonical ServicePoint entities."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from energy.data.repositories._master_upsert import (
    SERIAL_CHUNK_SIZE,
    get_by_connection_external_row,
    list_group_rows,
    list_primary_active_page,
    reassign_group_rows,
    tombstone_group_rows,
    upsert_by_business_key,
)
from energy.data.tables import ServicePointRecord
from energy.domain.models import (
    CommodityType,
    EntityRecordLifecycleState,
    ServicePoint,
    ServicePointLifecycleStatus,
    ServicePointRepositoryPort,
)
from seedwork import DomainError, Result


def service_point_to_domain(record: ServicePointRecord) -> ServicePoint:
    """Explicit dot-notation mapper from ORM ServicePointRecord to pure ServicePoint."""
    return ServicePoint(
        id=record.id,
        service_point_code=record.service_point_code,
        premise_code=record.premise_code,
        account_number=record.account_number,
        commodity_type=CommodityType(record.commodity_type),
        voltage_level=record.voltage_level,
        service_class=record.service_class,
        lifecycle_status=ServicePointLifecycleStatus(record.lifecycle_status),
        group_id=record.group_id,
        external_entity_id=record.external_entity_id,
        is_primary=record.is_primary,
        record_lifecycle_state=EntityRecordLifecycleState(record.record_lifecycle_state),
        source_connection_id=record.source_connection_id,
        source_event_id=record.source_event_id,
        updated_at_utc=record.updated_at_utc,
    )


def _apply_service_point(record: ServicePointRecord, sp: ServicePoint) -> None:
    record.service_point_code = sp.service_point_code
    record.premise_code = sp.premise_code
    record.account_number = sp.account_number
    record.commodity_type = sp.commodity_type.value
    record.voltage_level = sp.voltage_level
    record.service_class = sp.service_class
    record.lifecycle_status = sp.lifecycle_status.value
    record.is_primary = sp.is_primary
    record.record_lifecycle_state = sp.record_lifecycle_state.value
    if sp.group_id is not None:
        record.group_id = sp.group_id
    if sp.external_entity_id is not None:
        record.external_entity_id = sp.external_entity_id
    if sp.source_connection_id is not None:
        record.source_connection_id = sp.source_connection_id
    if sp.source_event_id is not None:
        record.source_event_id = sp.source_event_id
    if sp.updated_at_utc is not None:
        record.updated_at_utc = sp.updated_at_utc


class SqlAlchemyServicePointRepository(ServicePointRepositoryPort):
    """Session-bound SQLAlchemy repository for per-app canonical ServicePoint records."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, service_point_id: str) -> ServicePoint | None:
        record = await self._session.get(ServicePointRecord, service_point_id.strip())
        return None if record is None else service_point_to_domain(record)

    async def get_by_code(self, service_point_code: str) -> ServicePoint | None:
        stmt = (
            select(ServicePointRecord)
            .where(
                ServicePointRecord.service_point_code == service_point_code.strip(),
                ServicePointRecord.record_lifecycle_state
                == EntityRecordLifecycleState.ACTIVE.value,
            )
            .order_by(
                ServicePointRecord.is_primary.desc(), ServicePointRecord.updated_at_utc.desc()
            )
            .limit(1)
        )
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else service_point_to_domain(record)

    async def get_by_codes(self, service_point_codes: Sequence[str]) -> Mapping[str, ServicePoint]:
        cleaned = list(dict.fromkeys(c.strip() for c in service_point_codes if c.strip()))
        if not cleaned:
            return {}
        found: dict[str, ServicePoint] = {}
        for offset in range(0, len(cleaned), SERIAL_CHUNK_SIZE):
            chunk = cleaned[offset : offset + SERIAL_CHUNK_SIZE]
            stmt = (
                select(ServicePointRecord)
                .where(
                    ServicePointRecord.service_point_code.in_(chunk),
                    ServicePointRecord.record_lifecycle_state
                    == EntityRecordLifecycleState.ACTIVE.value,
                )
                .order_by(
                    ServicePointRecord.is_primary.desc(),
                    ServicePointRecord.updated_at_utc.desc(),
                )
            )
            for row in (await self._session.execute(stmt)).scalars().all():
                if row.service_point_code not in found:
                    found[row.service_point_code] = service_point_to_domain(row)
        return found

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> ServicePoint | None:
        return await get_by_connection_external_row(
            self._session,
            ServicePointRecord,
            connection_id=connection_id,
            external_entity_id=external_entity_id,
            to_domain=service_point_to_domain,
        )

    async def list_by_group(self, group_id: str) -> Sequence[ServicePoint]:
        return await list_group_rows(
            self._session,
            ServicePointRecord,
            group_id=group_id,
            to_domain=service_point_to_domain,
        )

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[ServicePoint]:
        return await list_primary_active_page(
            self._session,
            ServicePointRecord,
            after_id=after_id,
            limit=limit,
            to_domain=service_point_to_domain,
        )

    async def upsert(self, service_point: ServicePoint) -> Result[ServicePoint, DomainError]:
        if service_point.source_connection_id and service_point.external_entity_id:
            lock_stmt = (
                select(ServicePointRecord)
                .where(
                    ServicePointRecord.source_connection_id == service_point.source_connection_id,
                    ServicePointRecord.external_entity_id == service_point.external_entity_id,
                )
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            key_label = f"{service_point.source_connection_id}:{service_point.external_entity_id}"
        else:
            lock_stmt = (
                select(ServicePointRecord)
                .where(
                    ServicePointRecord.service_point_code == service_point.service_point_code,
                    ServicePointRecord.is_primary.is_(True),
                    ServicePointRecord.record_lifecycle_state
                    == EntityRecordLifecycleState.ACTIVE.value,
                )
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            key_label = service_point.service_point_code
        return await upsert_by_business_key(
            session=self._session,
            lock_stmt=lock_stmt,
            entity_name="ServicePoint",
            business_key=key_label,
            new_record=lambda: ServicePointRecord(
                id=service_point.id,
                service_point_code=service_point.service_point_code,
            ),
            apply_fields=lambda rec: _apply_service_point(rec, service_point),
            to_domain=service_point_to_domain,
        )

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        return await tombstone_group_rows(
            self._session,
            ServicePointRecord,
            group_id=group_id,
            updated_at_utc=updated_at_utc,
            extra_values={"lifecycle_status": ServicePointLifecycleStatus.RETIRED.value},
        )

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        return await reassign_group_rows(
            self._session,
            ServicePointRecord,
            from_group_id=from_group_id,
            to_group_id=to_group_id,
            updated_at_utc=updated_at_utc,
        )
