"""GridTopology 2-way CRUD entity sync mapping and declarative adapter (API-safe)."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from types import MappingProxyType

from database import SessionProviderPort
from energy.data.repositories import DatabaseProviderGridTopologyRepository
from energy.domain.models import (
    EnergyEntity,
    EntityRecordLifecycleState,
    GridTopology,
    GridTopologyRepositoryPort,
    PhaseConfiguration,
)
from entity_map import GemOperation
from entity_sync import (
    EntityCrudInboundCommand,
    EntitySyncOutboundIntent,
    ParentEntityRef,
    RepositorySyncAdapter,
    SyncableEntityRecord,
)
from seedwork import DomainError, JsonDict, JsonValue, Result, optional_non_empty_str

ALL_GRID_TOPOLOGY_SYNC_FIELDS: tuple[str, ...] = (
    "service_point_code",
    "substation_id",
    "feeder_id",
    "transformer_id",
    "phase_configuration",
)

GRID_TOPOLOGY_OUTBOUND_ENDPOINTS: Mapping[str, str] = MappingProxyType(
    {
        "oms": "/api/v1/grid-topology",
        "oracle_mdm": "/api/v1/grid-topology",
        "esri": "/api/v1/grid-topology",
    }
)


def parse_phase_configuration(raw: JsonValue) -> PhaseConfiguration | None:
    clean = optional_non_empty_str(raw)
    if clean is None:
        return None
    try:
        return PhaseConfiguration(clean.upper())
    except ValueError:
        return None


def extract_grid_topology_parent_ref(payload: JsonDict) -> ParentEntityRef | None:
    sp_code = optional_non_empty_str(payload.get("service_point_code"))
    if sp_code is None:
        return None
    return ParentEntityRef(
        entity_type=EnergyEntity.SERVICE_POINT.value,
        natural_key=sp_code,
        target_field_name="service_point_external_id",
        display_label="Service Point",
    )


def grid_topology_to_sync_record(topo: GridTopology) -> SyncableEntityRecord:
    fields = topo.to_sync_field_map()
    return SyncableEntityRecord(
        id=topo.id,
        entity_type=EnergyEntity.GRID_TOPOLOGY.value,
        natural_key=topo.service_point_code,
        lifecycle_status=topo.record_lifecycle_state.value,
        record_lifecycle_state=topo.record_lifecycle_state.value,
        sync_fields=fields,
        group_id=topo.group_id,
        source_connection_id=topo.source_connection_id,
        external_entity_id=topo.external_entity_id,
        is_primary=topo.is_primary,
        updated_at_utc=topo.updated_at_utc,
        parent_ref=extract_grid_topology_parent_ref(fields),
    )


def build_grid_topology(
    *,
    service_point_code: str,
    fields: JsonDict,
    operation: GemOperation,
    group_id: str,
    connection_id: str,
    external_entity_id: str,
    is_primary: bool,
    source_event_id: str | None,
    existing_id: str | None,
    now_utc: datetime | None,
) -> Result[GridTopology, DomainError]:
    rec_state = (
        EntityRecordLifecycleState.DELETED
        if operation is GemOperation.DELETE
        else EntityRecordLifecycleState.ACTIVE
    )
    return GridTopology.create(
        topology_id=existing_id,
        service_point_code=service_point_code,
        substation_id=optional_non_empty_str(fields.get("substation_id")),
        feeder_id=optional_non_empty_str(fields.get("feeder_id")),
        transformer_id=optional_non_empty_str(fields.get("transformer_id")),
        phase_configuration=parse_phase_configuration(fields.get("phase_configuration")),
        group_id=group_id,
        external_entity_id=external_entity_id,
        is_primary=is_primary,
        record_lifecycle_state=rec_state,
        source_connection_id=connection_id,
        source_event_id=source_event_id,
        updated_at_utc=now_utc,
    )


class GridTopologySyncAdapter(RepositorySyncAdapter[GridTopology]):
    """Declarative GIS GridTopology adapter backed by Root-1 RepositorySyncAdapter."""

    def __init__(self, topo_repo: GridTopologyRepositoryPort) -> None:
        async def _find_group_id(natural_key: str) -> str | None:
            existing = await topo_repo.get_by_service_point_code(natural_key)
            return existing.group_id if existing is not None else None

        def _build_in(
            cmd: EntityCrudInboundCommand,
            group_id: str,
            now_utc: datetime | None,
            existing_id: str | None,
        ) -> Result[GridTopology, DomainError]:
            return build_grid_topology(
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

        def _build_out(
            intent: EntitySyncOutboundIntent,
            target_external_id: str,
            existing_id: str | None,
            now_utc: datetime,
        ) -> Result[GridTopology, DomainError]:
            return build_grid_topology(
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

        super().__init__(
            entity_type=EnergyEntity.GRID_TOPOLOGY.value,
            natural_key_field="service_point_code",
            all_sync_fields=ALL_GRID_TOPOLOGY_SYNC_FIELDS,
            outbound_endpoints=GRID_TOPOLOGY_OUTBOUND_ENDPOINTS,
            repo=topo_repo,
            find_group_id=_find_group_id,
            to_record=grid_topology_to_sync_record,
            to_sync_fields=GridTopology.to_sync_field_map,
            build_inbound=_build_in,
            build_outbound=_build_out,
            persist=topo_repo.upsert,
            extract_parent_ref_fn=extract_grid_topology_parent_ref,
        )


def build_grid_topology_sync_adapter(
    db_provider: SessionProviderPort,
) -> GridTopologySyncAdapter:
    """Declarative syncable_entity_factory for Energy GridTopology entity sync."""
    return GridTopologySyncAdapter(DatabaseProviderGridTopologyRepository(db_provider))


__all__ = [
    "ALL_GRID_TOPOLOGY_SYNC_FIELDS",
    "GRID_TOPOLOGY_OUTBOUND_ENDPOINTS",
    "GridTopologySyncAdapter",
    "build_grid_topology",
    "build_grid_topology_sync_adapter",
    "extract_grid_topology_parent_ref",
    "grid_topology_to_sync_record",
]
