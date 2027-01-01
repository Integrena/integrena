"""Thin Premise SyncableEntityAdapterPort for platform entity_sync (PII-protected)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime

from database import SessionProviderPort
from energy.data.repositories import DatabaseProviderPremiseRepository
from energy.domain.models import EnergyEntity, Premise, PremiseRepositoryPort
from energy.use_cases.premise_sync._mapping import (
    ALL_PREMISE_SYNC_FIELDS,
    PREMISE_OUTBOUND_ENDPOINTS,
    build_premise,
    premise_to_sync_record,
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


class PremiseSyncAdapter(SyncableEntityAdapterPort):
    """Per-entity Premise adapter implementing platform SyncableEntityAdapterPort."""

    def __init__(self, premise_repo: PremiseRepositoryPort) -> None:
        self._repo = premise_repo

    @property
    def entity_type(self) -> str:
        return EnergyEntity.PREMISE.value

    @property
    def natural_key_field(self) -> str:
        return "premise_code"

    @property
    def contains_pii(self) -> bool:
        return True

    @property
    def all_sync_fields(self) -> tuple[str, ...]:
        return ALL_PREMISE_SYNC_FIELDS

    @property
    def outbound_endpoints(self) -> Mapping[str, str]:
        return PREMISE_OUTBOUND_ENDPOINTS

    def extract_parent_ref(self, payload: JsonDict) -> ParentEntityRef | None:
        _ = payload
        return None

    def project_inbound_fields(
        self, cmd: EntityCrudInboundCommand
    ) -> Result[JsonDict, DomainError]:
        built = build_premise(
            premise_code=cmd.natural_key,
            fields=cmd.payload,
            operation=cmd.operation,
            group_id=PREVIEW_GROUP_ID,
            connection_id=cmd.connection_id,
            external_entity_id=cmd.external_id,
            is_primary=cmd.is_primary,
            source_event_id=cmd.source_event_id,
            existing_id=None,
            now_utc=cmd.source_updated_at_utc,
        )
        return (
            Result.ok(built.unwrap().to_sync_field_map())
            if built.is_ok
            else Result.fail(built.unwrap_err())
        )

    async def find_group_id_by_natural_key(self, natural_key: str) -> str | None:
        existing = await self._repo.get_by_code(natural_key)
        return existing.group_id if existing is not None else None

    async def get_by_connection_external(
        self, *, connection_id: str, external_id: str
    ) -> SyncableEntityRecord | None:
        found = await self._repo.get_by_connection_external(
            connection_id=connection_id, external_entity_id=external_id
        )
        return premise_to_sync_record(found) if found is not None else None

    async def _save_built(
        self, built: Result[Premise, DomainError]
    ) -> Result[SyncableEntityRecord, DomainError]:
        if built.is_err:
            return Result.fail(built.unwrap_err())
        saved = await self._repo.upsert(built.unwrap())
        return (
            Result.ok(premise_to_sync_record(saved.unwrap()))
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
            build_premise(
                premise_code=cmd.natural_key,
                fields=cmd.payload,
                operation=cmd.operation,
                group_id=group_id,
                connection_id=cmd.connection_id,
                external_entity_id=cmd.external_id,
                is_primary=cmd.is_primary,
                source_event_id=cmd.source_event_id,
                existing_id=existing_id,
                now_utc=now_utc,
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
        return await self._save_built(
            build_premise(
                premise_code=(
                    optional_non_empty_str(intent.canonical_fields.get("premise_code"))
                    or intent.natural_key
                ),
                fields=intent.canonical_fields,
                operation=intent.operation,
                group_id=intent.group_id,
                connection_id=intent.target_connection_id,
                external_entity_id=target_external_id,
                is_primary=False,
                source_event_id=intent.intent_id,
                existing_id=existing_id,
                now_utc=now_utc,
            )
        )

    async def list_by_group(self, group_id: str) -> Sequence[SyncableEntityRecord]:
        return [premise_to_sync_record(p) for p in await self._repo.list_by_group(group_id)]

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
            premise_to_sync_record(p)
            for p in await self._repo.list_primary_page(after_id=after_id, limit=limit)
        ]

    def serialize_app_row(
        self, record: SyncableEntityRecord, *, masked: bool, maskers: PiiMaskers | None = None
    ) -> EntityAppRowDto:
        f = record.sync_fields
        raw_addr = optional_non_empty_str(f.get("street_address"))
        raw_lat = None if f.get("latitude") is None else str(f.get("latitude"))
        raw_lon = None if f.get("longitude") is None else str(f.get("longitude"))
        if masked:
            addr_val = maskers.mask_address(raw_addr) if maskers else ("***" if raw_addr else None)
            lat_val = "***" if raw_lat else None
            lon_val = "***" if raw_lon else None
        else:
            addr_val, lat_val, lon_val = raw_addr, raw_lat, raw_lon
        fields: dict[str, str | None] = {
            "premise_code": record.natural_key,
            "street_address": addr_val,
            "city": optional_non_empty_str(f.get("city")),
            "state_region": optional_non_empty_str(f.get("state_region")),
            "postal_code": optional_non_empty_str(f.get("postal_code")),
            "country_code": optional_non_empty_str(f.get("country_code")),
            "premise_type": optional_non_empty_str(f.get("premise_type")),
            "latitude": lat_val,
            "longitude": lon_val,
        }
        return EntityAppRowDto.from_record(record, fields)


def build_premise_sync_adapter(db_provider: SessionProviderPort) -> PremiseSyncAdapter:
    """Declarative syncable_entity_factory for Energy Premise 2-way CRUD sync."""
    return PremiseSyncAdapter(DatabaseProviderPremiseRepository(db_provider))


__all__ = [
    "ALL_PREMISE_SYNC_FIELDS",
    "PREMISE_OUTBOUND_ENDPOINTS",
    "PremiseSyncAdapter",
    "build_premise_sync_adapter",
]
