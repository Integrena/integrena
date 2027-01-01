"""Thin GridTopology SyncableEntityAdapterPort for platform entity_sync."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime

from database import SessionProviderPort
from energy.data.repositories import DatabaseProviderGridTopologyRepository
from energy.domain.models import EnergyEntity, GridTopology, GridTopologyRepositoryPort
from energy.use_cases.grid_topology_sync._mapping import (
    ALL_GRID_TOPOLOGY_SYNC_FIELDS,
    GRID_TOPOLOGY_OUTBOUND_ENDPOINTS,
    build_grid_topology,
    extract_grid_topology_parent_ref,
    grid_topology_to_sync_record,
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


class GridTopologySyncAdapter(SyncableEntityAdapterPort):
    """Per-entity GIS GridTopology adapter implementing platform SyncableEntityAdapterPort."""

    def __init__(self, topo_repo: GridTopologyRepositoryPort) -> None:
        self._repo = topo_repo

    @property
    def entity_type(self) -> str:
        return EnergyEntity.GRID_TOPOLOGY.value

    @property
    def natural_key_field(self) -> str:
        return "service_point_code"

    @property
    def contains_pii(self) -> bool:
        return False

    @property
    def all_sync_fields(self) -> tuple[str, ...]:
        return ALL_GRID_TOPOLOGY_SYNC_FIELDS

    @property
    def outbound_endpoints(self) -> Mapping[str, str]:
        return GRID_TOPOLOGY_OUTBOUND_ENDPOINTS

    def extract_parent_ref(self, payload: JsonDict) -> ParentEntityRef | None:
        return extract_grid_topology_parent_ref(payload)

    def project_inbound_fields(
        self, cmd: EntityCrudInboundCommand
    ) -> Result[JsonDict, DomainError]:
        built = build_grid_topology(
            service_point_code=cmd.natural_key,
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
        existing = await self._repo.get_by_service_point_code(natural_key)
        return existing.group_id if existing is not None else None

    async def get_by_connection_external(
        self, *, connection_id: str, external_id: str
    ) -> SyncableEntityRecord | None:
        found = await self._repo.get_by_connection_external(
            connection_id=connection_id, external_entity_id=external_id
        )
        return grid_topology_to_sync_record(found) if found is not None else None

    async def _save_built(
        self, built: Result[GridTopology, DomainError]
    ) -> Result[SyncableEntityRecord, DomainError]:
        if built.is_err:
            return Result.fail(built.unwrap_err())
        saved = await self._repo.upsert(built.unwrap())
        return (
            Result.ok(grid_topology_to_sync_record(saved.unwrap()))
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
            build_grid_topology(
                service_point_code=cmd.natural_key,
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
            build_grid_topology(
                service_point_code=(
                    optional_non_empty_str(intent.canonical_fields.get("service_point_code"))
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
        return [grid_topology_to_sync_record(t) for t in await self._repo.list_by_group(group_id)]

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
            grid_topology_to_sync_record(t)
            for t in await self._repo.list_primary_page(after_id=after_id, limit=limit)
        ]

    def serialize_app_row(
        self, record: SyncableEntityRecord, *, masked: bool, maskers: PiiMaskers | None = None
    ) -> EntityAppRowDto:
        _ = (masked, maskers)
        f = record.sync_fields
        fields: dict[str, str | None] = {
            k: (None if f.get(k) is None else str(f.get(k))) for k in ALL_GRID_TOPOLOGY_SYNC_FIELDS
        }
        return EntityAppRowDto.from_record(record, fields)


def build_grid_topology_sync_adapter(
    db_provider: SessionProviderPort,
) -> GridTopologySyncAdapter:
    """Declarative syncable_entity_factory for Energy GridTopology entity sync."""
    return GridTopologySyncAdapter(DatabaseProviderGridTopologyRepository(db_provider))


__all__ = [
    "ALL_GRID_TOPOLOGY_SYNC_FIELDS",
    "GRID_TOPOLOGY_OUTBOUND_ENDPOINTS",
    "GridTopologySyncAdapter",
    "build_grid_topology_sync_adapter",
]
