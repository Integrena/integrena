"""Explicit SQLAlchemy Data Mapper repository for per-app canonical Premise entities."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from energy.data.repositories._master_upsert import (
    get_by_connection_external_row,
    list_group_rows,
    list_primary_active_page,
    reassign_group_rows,
    tombstone_group_rows,
    upsert_by_business_key,
)
from energy.data.tables import PremiseRecord
from energy.domain.models import (
    EntityRecordLifecycleState,
    Premise,
    PremiseRepositoryPort,
    PremiseType,
)
from seedwork import DomainError, Result


def premise_to_domain(record: PremiseRecord) -> Premise:
    """Explicit dot-notation mapper from ORM PremiseRecord to pure Premise."""
    return Premise(
        id=record.id,
        premise_code=record.premise_code,
        street_address=record.street_address,
        city=record.city,
        state_region=record.state_region,
        postal_code=record.postal_code,
        country_code=record.country_code,
        premise_type=PremiseType(record.premise_type) if record.premise_type else None,
        latitude=record.latitude,
        longitude=record.longitude,
        group_id=record.group_id,
        external_entity_id=record.external_entity_id,
        is_primary=record.is_primary,
        record_lifecycle_state=EntityRecordLifecycleState(record.record_lifecycle_state),
        source_connection_id=record.source_connection_id,
        source_event_id=record.source_event_id,
        updated_at_utc=record.updated_at_utc,
    )


def _apply_premise(record: PremiseRecord, premise: Premise) -> None:
    record.premise_code = premise.premise_code
    record.street_address = premise.street_address
    record.city = premise.city
    record.state_region = premise.state_region
    record.postal_code = premise.postal_code
    record.country_code = premise.country_code
    record.premise_type = premise.premise_type.value if premise.premise_type else None
    record.latitude = premise.latitude
    record.longitude = premise.longitude
    record.is_primary = premise.is_primary
    record.record_lifecycle_state = premise.record_lifecycle_state.value
    if premise.group_id is not None:
        record.group_id = premise.group_id
    if premise.external_entity_id is not None:
        record.external_entity_id = premise.external_entity_id
    if premise.source_connection_id is not None:
        record.source_connection_id = premise.source_connection_id
    if premise.source_event_id is not None:
        record.source_event_id = premise.source_event_id
    if premise.updated_at_utc is not None:
        record.updated_at_utc = premise.updated_at_utc


class SqlAlchemyPremiseRepository(PremiseRepositoryPort):
    """Session-bound SQLAlchemy repository for per-app canonical Premise records."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, premise_id: str) -> Premise | None:
        record = await self._session.get(PremiseRecord, premise_id.strip())
        return None if record is None else premise_to_domain(record)

    async def get_by_code(self, premise_code: str) -> Premise | None:
        stmt = (
            select(PremiseRecord)
            .where(
                PremiseRecord.premise_code == premise_code.strip(),
                PremiseRecord.record_lifecycle_state == EntityRecordLifecycleState.ACTIVE.value,
            )
            .order_by(PremiseRecord.is_primary.desc(), PremiseRecord.updated_at_utc.desc())
            .limit(1)
        )
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else premise_to_domain(record)

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> Premise | None:
        return await get_by_connection_external_row(
            self._session,
            PremiseRecord,
            connection_id=connection_id,
            external_entity_id=external_entity_id,
            to_domain=premise_to_domain,
        )

    async def list_by_group(self, group_id: str) -> Sequence[Premise]:
        return await list_group_rows(
            self._session, PremiseRecord, group_id=group_id, to_domain=premise_to_domain
        )

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[Premise]:
        return await list_primary_active_page(
            self._session,
            PremiseRecord,
            after_id=after_id,
            limit=limit,
            to_domain=premise_to_domain,
        )

    async def upsert(self, premise: Premise) -> Result[Premise, DomainError]:
        if premise.source_connection_id and premise.external_entity_id:
            lock_stmt = (
                select(PremiseRecord)
                .where(
                    PremiseRecord.source_connection_id == premise.source_connection_id,
                    PremiseRecord.external_entity_id == premise.external_entity_id,
                )
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            key_label = f"{premise.source_connection_id}:{premise.external_entity_id}"
        else:
            lock_stmt = (
                select(PremiseRecord)
                .where(
                    PremiseRecord.premise_code == premise.premise_code,
                    PremiseRecord.is_primary.is_(True),
                    PremiseRecord.record_lifecycle_state == EntityRecordLifecycleState.ACTIVE.value,
                )
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            key_label = premise.premise_code
        return await upsert_by_business_key(
            session=self._session,
            lock_stmt=lock_stmt,
            entity_name="Premise",
            business_key=key_label,
            new_record=lambda: PremiseRecord(id=premise.id, premise_code=premise.premise_code),
            apply_fields=lambda rec: _apply_premise(rec, premise),
            to_domain=premise_to_domain,
        )

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        return await tombstone_group_rows(
            self._session, PremiseRecord, group_id=group_id, updated_at_utc=updated_at_utc
        )

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        return await reassign_group_rows(
            self._session,
            PremiseRecord,
            from_group_id=from_group_id,
            to_group_id=to_group_id,
            updated_at_utc=updated_at_utc,
        )
