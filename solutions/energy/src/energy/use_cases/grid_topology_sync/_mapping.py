"""Pure GridTopology payload parsing, domain mapping, and SyncableEntityRecord projection."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from types import MappingProxyType

from energy.domain.models import (
    EnergyEntity,
    EntityRecordLifecycleState,
    GridTopology,
    PhaseConfiguration,
)
from entity_map import GemOperation
from entity_sync import ParentEntityRef, SyncableEntityRecord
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
