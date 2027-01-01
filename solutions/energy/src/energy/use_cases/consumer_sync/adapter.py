"""Thin Consumer SyncableEntityAdapterPort bridging platform entity_sync to ConsumerRepository."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime

from database import SessionProviderPort
from energy.data.repositories import DatabaseProviderConsumerRepository
from energy.domain.models import Consumer, ConsumerRepositoryPort, EnergyEntity
from energy.use_cases.consumer_sync._mapping import (
    ALL_CONSUMER_SYNC_FIELDS,
    CONSUMER_OUTBOUND_ENDPOINTS,
    build_consumer,
    consumer_to_sync_record,
)
from entity_sync import (
    PREVIEW_GROUP_ID,
    EntityAppRowDto,
    EntityCrudInboundCommand,
    EntitySyncOutboundIntent,
    ParentEntityRef,
    PiiMaskers,
    SyncableEntityAdapterPort,
    SyncableEntityRecord,
)
from seedwork import DomainError, JsonDict, Result, optional_non_empty_str


class ConsumerSyncAdapter(SyncableEntityAdapterPort):
    """Per-entity Consumer adapter implementing platform SyncableEntityAdapterPort."""

    def __init__(self, consumer_repo: ConsumerRepositoryPort) -> None:
        self._repo = consumer_repo

    @property
    def entity_type(self) -> str:
        return EnergyEntity.CONSUMER.value

    @property
    def natural_key_field(self) -> str:
        return "account_number"

    @property
    def contains_pii(self) -> bool:
        return True

    @property
    def all_sync_fields(self) -> tuple[str, ...]:
        return ALL_CONSUMER_SYNC_FIELDS

    @property
    def outbound_endpoints(self) -> Mapping[str, str]:
        return CONSUMER_OUTBOUND_ENDPOINTS

    def extract_parent_ref(self, payload: JsonDict) -> ParentEntityRef | None:
        _ = payload
        return None

    def project_inbound_fields(
        self, cmd: EntityCrudInboundCommand
    ) -> Result[JsonDict, DomainError]:
        built = build_consumer(
            account_number=cmd.natural_key,
            fields=cmd.payload,
            operation=cmd.operation,
            group_id=PREVIEW_GROUP_ID,
            connection_id=cmd.connection_id,
            external_entity_id=cmd.external_id,
            is_primary=cmd.is_primary,
            source_event_id=cmd.source_event_id,
            existing_id=None,
            now_utc=None,
            require_name=True,
        )
        return (
            Result.ok(built.unwrap().to_sync_field_map())
            if built.is_ok
            else Result.fail(built.unwrap_err())
        )

    async def find_group_id_by_natural_key(self, natural_key: str) -> str | None:
        existing = await self._repo.get_by_account_number(natural_key)
        return existing.group_id if existing is not None else None

    async def get_by_connection_external(
        self, *, connection_id: str, external_id: str
    ) -> SyncableEntityRecord | None:
        found = await self._repo.get_by_connection_external(
            connection_id=connection_id, external_entity_id=external_id
        )
        return consumer_to_sync_record(found) if found is not None else None

    async def _save_built(
        self, built: Result[Consumer, DomainError]
    ) -> Result[SyncableEntityRecord, DomainError]:
        if built.is_err:
            return Result.fail(built.unwrap_err())
        saved = await self._repo.upsert(built.unwrap())
        return (
            Result.ok(consumer_to_sync_record(saved.unwrap()))
            if saved.is_ok
            else Result.fail(saved.unwrap_err())
        )

    async def upsert_inbound(
        self,
        cmd: EntityCrudInboundCommand,
        *,
        group_id: str,
        now_utc: datetime,
        existing_id: str | None,
    ) -> Result[SyncableEntityRecord, DomainError]:
        return await self._save_built(
            build_consumer(
                account_number=cmd.natural_key,
                fields=cmd.payload,
                operation=cmd.operation,
                group_id=group_id,
                connection_id=cmd.connection_id,
                external_entity_id=cmd.external_id,
                is_primary=cmd.is_primary,
                source_event_id=cmd.source_event_id,
                existing_id=existing_id,
                now_utc=now_utc,
                require_name=True,
            )
        )

    async def upsert_outbound_target(
        self,
        intent: EntitySyncOutboundIntent,
        *,
        target_external_id: str,
        existing_id: str | None,
        now_utc: datetime,
    ) -> Result[SyncableEntityRecord, DomainError]:
        acct = (
            optional_non_empty_str(intent.canonical_fields.get("account_number"))
            or intent.natural_key
            or intent.group_id
        )
        return await self._save_built(
            build_consumer(
                account_number=acct,
                fields=intent.canonical_fields,
                operation=intent.operation,
                group_id=intent.group_id,
                connection_id=intent.target_connection_id,
                external_entity_id=target_external_id,
                is_primary=False,
                source_event_id=intent.intent_id,
                existing_id=existing_id,
                now_utc=now_utc,
                require_name=False,
            )
        )

    async def list_by_group(self, group_id: str) -> Sequence[SyncableEntityRecord]:
        return [consumer_to_sync_record(c) for c in await self._repo.list_by_group(group_id)]

    async def tombstone_by_group(
        self, *, group_id: str, now_utc: datetime
    ) -> Result[int, DomainError]:
        return await self._repo.tombstone_by_group(group_id=group_id, updated_at_utc=now_utc)

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, now_utc: datetime
    ) -> Result[int, DomainError]:
        return await self._repo.reassign_group(
            from_group_id=from_group_id, to_group_id=to_group_id, updated_at_utc=now_utc
        )

    async def list_page_after(
        self, *, after_id: str | None, limit: int
    ) -> Sequence[SyncableEntityRecord]:
        return [
            consumer_to_sync_record(c)
            for c in await self._repo.list_primary_page(after_id=after_id, limit=limit)
        ]

    def serialize_app_row(
        self, record: SyncableEntityRecord, *, masked: bool, maskers: PiiMaskers | None = None
    ) -> EntityAppRowDto:
        f = record.sync_fields
        raw_name = str(f.get("full_name") or "")
        raw_email, raw_phone = (
            optional_non_empty_str(f.get("email")),
            optional_non_empty_str(f.get("phone")),
        )
        if masked:
            name_val = maskers.mask_name(raw_name) if maskers else "***"
            email_val = maskers.mask_email(raw_email) if maskers else ("***" if raw_email else None)
            phone_val = maskers.mask_phone(raw_phone) if maskers else ("***" if raw_phone else None)
        else:
            name_val, email_val, phone_val = raw_name, raw_email, raw_phone
        fields: dict[str, str | None] = {
            "account_number": record.natural_key,
            "full_name": name_val,
            "consumer_type": optional_non_empty_str(f.get("consumer_type")),
            "email": email_val,
            "phone": phone_val,
            "billing_cycle": optional_non_empty_str(f.get("billing_cycle")),
            "tariff_category": optional_non_empty_str(f.get("tariff_category")),
            "sanctioned_load_kw": optional_non_empty_str(f.get("sanctioned_load_kw")),
            "lifecycle_status": record.lifecycle_status,
        }
        return EntityAppRowDto.from_record(record, fields)


def build_consumer_sync_adapter(db_provider: SessionProviderPort) -> ConsumerSyncAdapter:
    """Declarative syncable_entity_factory for Energy Consumer 2-way CRUD sync."""
    return ConsumerSyncAdapter(DatabaseProviderConsumerRepository(db_provider))


__all__ = [
    "ALL_CONSUMER_SYNC_FIELDS",
    "CONSUMER_OUTBOUND_ENDPOINTS",
    "ConsumerSyncAdapter",
    "build_consumer_sync_adapter",
]
