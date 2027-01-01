"""Explicit SQLAlchemy Data Mapper repository for per-app standardized Consumer entities."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from database.interceptors import intercept_db_errors
from energy.data.repositories._master_upsert import SERIAL_CHUNK_SIZE, upsert_by_business_key
from energy.data.tables import ConsumerRecord
from energy.domain.models import (
    Consumer,
    ConsumerLifecycleStatus,
    ConsumerRepositoryPort,
    ConsumerType,
    EntityRecordLifecycleState,
)
from seedwork import (
    DomainError,
    Result,
    require_aware_utc,
)


def consumer_to_domain(record: ConsumerRecord) -> Consumer:
    """Explicit dot-notation mapper from ORM ConsumerRecord to pure Consumer."""
    return Consumer(
        id=record.id,
        account_number=record.account_number,
        full_name=record.full_name,
        consumer_type=ConsumerType(record.consumer_type),
        email=record.email,
        phone=record.phone,
        billing_cycle=record.billing_cycle,
        tariff_category=record.tariff_category,
        sanctioned_load_kw=record.sanctioned_load_kw,
        lifecycle_status=ConsumerLifecycleStatus(record.lifecycle_status),
        is_life_support=record.is_life_support,
        is_critical_infrastructure=record.is_critical_infrastructure,
        effective_from_utc=record.effective_from_utc,
        group_id=record.group_id,
        external_entity_id=record.external_entity_id,
        is_primary=record.is_primary,
        record_lifecycle_state=EntityRecordLifecycleState(record.record_lifecycle_state),
        vendor_attributes=dict(record.vendor_attributes_json or {}),
        source_connection_id=record.source_connection_id,
        source_event_id=record.source_event_id,
        updated_at_utc=record.updated_at_utc,
    )


def _apply_consumer(record: ConsumerRecord, consumer: Consumer) -> None:
    record.account_number = consumer.account_number
    record.full_name = consumer.full_name
    record.consumer_type = consumer.consumer_type.value
    record.email = consumer.email
    record.phone = consumer.phone
    record.billing_cycle = consumer.billing_cycle
    record.tariff_category = consumer.tariff_category
    record.sanctioned_load_kw = consumer.sanctioned_load_kw
    record.lifecycle_status = consumer.lifecycle_status.value
    record.record_lifecycle_state = consumer.record_lifecycle_state.value
    record.is_life_support = consumer.is_life_support
    record.is_critical_infrastructure = consumer.is_critical_infrastructure
    record.effective_from_utc = consumer.effective_from_utc
    record.is_primary = consumer.is_primary
    if consumer.group_id is not None:
        record.group_id = consumer.group_id
    if consumer.external_entity_id is not None:
        record.external_entity_id = consumer.external_entity_id
    record.vendor_attributes_json = dict(consumer.vendor_attributes)
    if consumer.source_connection_id is not None:
        record.source_connection_id = consumer.source_connection_id
    if consumer.source_event_id is not None:
        record.source_event_id = consumer.source_event_id
    if consumer.updated_at_utc is not None:
        record.updated_at_utc = consumer.updated_at_utc


class SqlAlchemyConsumerRepository(ConsumerRepositoryPort):
    """Session-bound SQLAlchemy repository for per-app standardized Consumer records."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, consumer_id: str) -> Consumer | None:
        record = await self._session.get(ConsumerRecord, consumer_id.strip())
        return None if record is None else consumer_to_domain(record)

    async def get_by_account_number(self, account_number: str) -> Consumer | None:
        stmt = (
            select(ConsumerRecord)
            .where(
                ConsumerRecord.account_number == account_number.strip(),
                ConsumerRecord.record_lifecycle_state == EntityRecordLifecycleState.ACTIVE.value,
            )
            .order_by(ConsumerRecord.is_primary.desc(), ConsumerRecord.updated_at_utc.desc())
            .limit(1)
        )
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else consumer_to_domain(record)

    async def get_by_account_numbers(
        self, account_numbers: Sequence[str]
    ) -> Mapping[str, Consumer]:
        cleaned = list(dict.fromkeys(a.strip() for a in account_numbers if a.strip()))
        if not cleaned:
            return {}
        found: dict[str, Consumer] = {}
        for offset in range(0, len(cleaned), SERIAL_CHUNK_SIZE):
            chunk = cleaned[offset : offset + SERIAL_CHUNK_SIZE]
            stmt = (
                select(ConsumerRecord)
                .where(
                    ConsumerRecord.account_number.in_(chunk),
                    ConsumerRecord.record_lifecycle_state
                    == EntityRecordLifecycleState.ACTIVE.value,
                )
                .order_by(ConsumerRecord.is_primary.desc(), ConsumerRecord.updated_at_utc.desc())
            )
            for row in (await self._session.execute(stmt)).scalars().all():
                if row.account_number not in found:
                    found[row.account_number] = consumer_to_domain(row)
        return found

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> Consumer | None:
        stmt = select(ConsumerRecord).where(
            ConsumerRecord.source_connection_id == connection_id.strip(),
            ConsumerRecord.external_entity_id == external_entity_id.strip(),
        )
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else consumer_to_domain(record)

    async def list_by_group(self, group_id: str) -> Sequence[Consumer]:
        stmt = (
            select(ConsumerRecord)
            .where(ConsumerRecord.group_id == group_id.strip())
            .order_by(ConsumerRecord.is_primary.desc(), ConsumerRecord.source_connection_id.asc())
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return [consumer_to_domain(row) for row in rows]

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[Consumer]:
        clamped = max(1, min(limit, 1000))
        stmt = select(ConsumerRecord).where(
            ConsumerRecord.is_primary.is_(True),
            ConsumerRecord.record_lifecycle_state == EntityRecordLifecycleState.ACTIVE.value,
        )
        if after_id and after_id.strip():
            stmt = stmt.where(ConsumerRecord.id > after_id.strip())
        stmt = stmt.order_by(ConsumerRecord.id.asc()).limit(clamped)
        rows = (await self._session.execute(stmt)).scalars().all()
        return [consumer_to_domain(row) for row in rows]

    async def upsert(self, consumer: Consumer) -> Result[Consumer, DomainError]:
        if consumer.source_connection_id and consumer.external_entity_id:
            lock_stmt = (
                select(ConsumerRecord)
                .where(
                    ConsumerRecord.source_connection_id == consumer.source_connection_id,
                    ConsumerRecord.external_entity_id == consumer.external_entity_id,
                )
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            key_label = f"{consumer.source_connection_id}:{consumer.external_entity_id}"
        else:
            lock_stmt = (
                select(ConsumerRecord)
                .where(
                    ConsumerRecord.account_number == consumer.account_number,
                    ConsumerRecord.is_primary.is_(True),
                )
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            key_label = consumer.account_number
        return await upsert_by_business_key(
            session=self._session,
            lock_stmt=lock_stmt,
            entity_name="Consumer",
            business_key=key_label,
            new_record=lambda: ConsumerRecord(
                id=consumer.id, account_number=consumer.account_number
            ),
            apply_fields=lambda rec: _apply_consumer(rec, consumer),
            to_domain=consumer_to_domain,
        )

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        ts_err = require_aware_utc(updated_at_utc, "updated_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_ts = updated_at_utc.astimezone(UTC)
        stmt = (
            update(ConsumerRecord)
            .where(ConsumerRecord.group_id == group_id.strip())
            .values(
                record_lifecycle_state=EntityRecordLifecycleState.DELETED.value,
                lifecycle_status=ConsumerLifecycleStatus.PERMANENT_DISCONNECTED.value,
                updated_at_utc=utc_ts,
            )
            .returning(ConsumerRecord.id)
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
            update(ConsumerRecord)
            .where(ConsumerRecord.group_id == from_group_id.strip())
            .values(
                group_id=to_group_id.strip(),
                is_primary=False,
                updated_at_utc=utc_ts,
            )
            .returning(ConsumerRecord.id)
        )
        async with self._session.begin_nested(), intercept_db_errors():
            updated_ids = (await self._session.scalars(stmt)).all()
        return Result.ok(len(updated_ids))
