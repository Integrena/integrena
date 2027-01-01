"""Thin SCD Type-2 MeterAsset SyncableEntityAdapterPort for platform entity_sync."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta

from database import SessionProviderPort
from energy.data.repositories import DatabaseProviderMeterAssetRepository
from energy.domain.models import EnergyEntity, MeterAssetRepositoryPort
from energy.use_cases.meter_asset_sync._mapping import (
    ALL_METER_ASSET_SYNC_FIELDS,
    METER_ASSET_OUTBOUND_ENDPOINTS,
    build_meter_asset,
    extract_meter_parent_ref,
    meter_asset_to_sync_record,
)
from entity_map.domain import GemOperation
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


class MeterAssetSyncAdapter(SyncableEntityAdapterPort):
    """Per-entity SCD Type-2 MeterAsset adapter implementing SyncableEntityAdapterPort."""

    def __init__(self, meter_repo: MeterAssetRepositoryPort) -> None:
        self._repo = meter_repo

    @property
    def entity_type(self) -> str:
        return EnergyEntity.METER_ASSET.value

    @property
    def natural_key_field(self) -> str:
        return "meter_serial"

    @property
    def contains_pii(self) -> bool:
        return False

    @property
    def all_sync_fields(self) -> tuple[str, ...]:
        return ALL_METER_ASSET_SYNC_FIELDS

    @property
    def outbound_endpoints(self) -> Mapping[str, str]:
        return METER_ASSET_OUTBOUND_ENDPOINTS

    def extract_parent_ref(self, payload: JsonDict) -> ParentEntityRef | None:
        return extract_meter_parent_ref(payload)

    def project_inbound_fields(
        self, cmd: EntityCrudInboundCommand
    ) -> Result[JsonDict, DomainError]:
        built = build_meter_asset(
            meter_serial=cmd.natural_key,
            fields=cmd.payload,
            operation=cmd.operation,
            effective_from_utc=cmd.source_updated_at_utc,
            group_id=PREVIEW_GROUP_ID,
            connection_id=cmd.connection_id,
            external_entity_id=cmd.external_id,
            is_primary=cmd.is_primary,
            source_event_id=cmd.source_event_id,
            now_utc=cmd.source_updated_at_utc,
        )
        return (
            Result.ok(built.unwrap().to_sync_field_map())
            if built.is_ok
            else Result.fail(built.unwrap_err())
        )

    async def find_group_id_by_natural_key(self, natural_key: str) -> str | None:
        existing = await self._repo.get_current_by_serial(natural_key)
        return existing.group_id if existing is not None else None

    async def get_by_connection_external(
        self, *, connection_id: str, external_id: str
    ) -> SyncableEntityRecord | None:
        found = await self._repo.get_by_connection_external(
            connection_id=connection_id, external_entity_id=external_id
        )
        return meter_asset_to_sync_record(found) if found is not None else None

    async def _next_effective_from(
        self, *, connection_id: str, external_id: str, candidate: datetime
    ) -> datetime:
        utc_cand = candidate.astimezone(UTC)
        existing = await self._repo.get_by_connection_external(
            connection_id=connection_id, external_entity_id=external_id
        )
        if existing is not None and utc_cand <= existing.effective_from_utc:
            return existing.effective_from_utc + timedelta(microseconds=1)
        return utc_cand

    async def _upsert_version(
        self,
        *,
        meter_serial: str,
        fields: JsonDict,
        operation: GemOperation,
        candidate_ts: datetime,
        group_id: str,
        connection_id: str,
        external_entity_id: str,
        is_primary: bool,
        source_event_id: str | None,
        now_utc: datetime,
    ) -> Result[SyncableEntityRecord, DomainError]:
        eff_from = await self._next_effective_from(
            connection_id=connection_id, external_id=external_entity_id, candidate=candidate_ts
        )
        built = build_meter_asset(
            meter_serial=meter_serial,
            fields=fields,
            operation=operation,
            effective_from_utc=eff_from,
            group_id=group_id,
            connection_id=connection_id,
            external_entity_id=external_entity_id,
            is_primary=is_primary,
            source_event_id=source_event_id,
            now_utc=now_utc,
        )
        if built.is_err:
            return Result.fail(built.unwrap_err())
        saved = await self._repo.upsert_scd2(built.unwrap())
        return (
            Result.ok(meter_asset_to_sync_record(saved.unwrap()))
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
        _ = existing_id
        return await self._upsert_version(
            meter_serial=cmd.natural_key,
            fields=cmd.payload,
            operation=cmd.operation,
            candidate_ts=cmd.source_updated_at_utc,
            group_id=group_id,
            connection_id=cmd.connection_id,
            external_entity_id=cmd.external_id,
            is_primary=cmd.is_primary,
            source_event_id=cmd.source_event_id,
            now_utc=now_utc,
        )

    async def upsert_outbound_target(
        self,
        intent: EntitySyncOutboundIntent,
        *,
        target_external_id: str,
        existing_id: str | None,
        now_utc: datetime,
    ) -> Result[SyncableEntityRecord, DomainError]:
        _ = existing_id
        res = await self._upsert_version(
            meter_serial=(
                optional_non_empty_str(intent.canonical_fields.get("meter_serial"))
                or intent.natural_key
            ),
            fields=intent.canonical_fields,
            operation=intent.operation,
            candidate_ts=now_utc,
            group_id=intent.group_id,
            connection_id=intent.target_connection_id,
            external_entity_id=target_external_id,
            is_primary=False,
            source_event_id=intent.intent_id,
            now_utc=now_utc,
        )
        if res.is_ok and intent.operation is GemOperation.DELETE:
            tomb_res = await self._repo.tombstone_by_group(
                group_id=intent.group_id, updated_at_utc=now_utc
            )
            if tomb_res.is_err:
                return Result.fail(tomb_res.unwrap_err())
        return res

    async def list_by_group(self, group_id: str) -> Sequence[SyncableEntityRecord]:
        return [meter_asset_to_sync_record(a) for a in await self._repo.list_by_group(group_id)]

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
            meter_asset_to_sync_record(a)
            for a in await self._repo.list_primary_page(after_id=after_id, limit=limit)
        ]

    def serialize_app_row(
        self, record: SyncableEntityRecord, *, masked: bool, maskers: PiiMaskers | None = None
    ) -> EntityAppRowDto:
        _ = (masked, maskers)
        f = record.sync_fields
        fields: dict[str, str | None] = {
            k: (None if f.get(k) is None else str(f.get(k))) for k in ALL_METER_ASSET_SYNC_FIELDS
        }
        return EntityAppRowDto.from_record(record, fields)


def build_meter_asset_sync_adapter(db_provider: SessionProviderPort) -> MeterAssetSyncAdapter:
    """Declarative syncable_entity_factory for Energy MeterAsset SCD-2 2-way sync."""
    return MeterAssetSyncAdapter(DatabaseProviderMeterAssetRepository(db_provider))


__all__ = [
    "ALL_METER_ASSET_SYNC_FIELDS",
    "METER_ASSET_OUTBOUND_ENDPOINTS",
    "MeterAssetSyncAdapter",
    "build_meter_asset_sync_adapter",
]
