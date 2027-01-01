"""Unit tests for GridTopologySyncAdapter parent ServicePoint ref, phase config, and group ops."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from energy.domain.models import EnergyEntity, EntityRecordLifecycleState
from energy.use_cases.grid_topology_sync.adapter import GridTopologySyncAdapter
from entity_map.domain import GemOperation
from entity_sync import EntityCrudInboundCommand, EntitySyncOutboundIntent

from ..workflows._fakes import InMemoryGridTopologyRepo

_NOW = datetime(2027, 1, 1, 10, 0, tzinfo=UTC)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_grid_topology_adapter_extracts_service_point_parent_ref() -> None:
    repo = InMemoryGridTopologyRepo()
    adapter = GridTopologySyncAdapter(repo)
    assert adapter.entity_type == EnergyEntity.GRID_TOPOLOGY.value
    assert adapter.natural_key_field == "service_point_code"
    assert adapter.contains_pii is False

    cmd = EntityCrudInboundCommand(
        entity_type=EnergyEntity.GRID_TOPOLOGY.value,
        connection_id="conn_esri",
        app_slug="esri",
        external_entity="GridTopology",
        external_id="GIS-TOPO-500",
        natural_key="SP-500",
        operation=GemOperation.CREATE,
        payload={
            "service_point_code": "SP-500",
            "substation_id": "SUB-NORTH-01",
            "feeder_id": "FDR-12A",
            "transformer_id": "TX-9004",
            "phase_configuration": "ABC",
        },
        source_updated_at_utc=_NOW,
        trace_id="ig_trc_topo_1",
        is_primary=True,
    )
    saved = (
        await adapter.upsert_inbound(cmd, group_id="ig_grp_topo_1", now_utc=_NOW, existing_id=None)
    ).unwrap()
    assert saved.parent_ref is not None
    assert saved.parent_ref.entity_type == EnergyEntity.SERVICE_POINT.value
    assert saved.parent_ref.natural_key == "SP-500"
    assert saved.parent_ref.target_field_name == "service_point_external_id"
    assert await adapter.find_group_id_by_natural_key("SP-500") == "ig_grp_topo_1"

    dto = adapter.serialize_app_row(saved, masked=True)
    assert dto.fields["substation_id"] == "SUB-NORTH-01"
    assert dto.fields["feeder_id"] == "FDR-12A"
    assert dto.fields["transformer_id"] == "TX-9004"
    assert dto.fields["phase_configuration"] == "ABC"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_grid_topology_adapter_outbound_upsert_reassign_tombstone() -> None:
    repo = InMemoryGridTopologyRepo()
    adapter = GridTopologySyncAdapter(repo)
    intent = EntitySyncOutboundIntent.create(
        intent_id="ig_int_topo_1",
        route_id="ig_rte_topo_1",
        origin_trace_id="ig_trc_topo_out",
        projected_hash="hash_topo_1",
        entity_type=EnergyEntity.GRID_TOPOLOGY.value,
        group_id="ig_grp_topo_a",
        natural_key="SP-600",
        operation=GemOperation.CREATE,
        source_connection_id="conn_esri",
        target_connection_id="conn_oms",
        target_app_slug="oms",
        target_external_entity="GridTopology",
        target_external_id=None,
        canonical_fields={
            "service_point_code": "SP-600",
            "substation_id": "SUB-WEST-02",
            "feeder_id": "FDR-22B",
            "transformer_id": "TX-7701",
            "phase_configuration": "A",
        },
        source_updated_at_utc=_NOW,
    )
    saved = (
        await adapter.upsert_outbound_target(
            intent, target_external_id="OMS-TOPO-600", existing_id=None, now_utc=_NOW
        )
    ).unwrap()
    assert saved.is_primary is False
    assert (
        await adapter.get_by_connection_external(
            connection_id="conn_oms", external_id="OMS-TOPO-600"
        )
    ) is not None

    assert (
        await adapter.reassign_group(
            from_group_id="ig_grp_topo_a",
            to_group_id="ig_grp_topo_b",
            now_utc=_NOW + timedelta(seconds=5),
        )
    ).unwrap() == 1
    assert (
        await adapter.tombstone_by_group(
            group_id="ig_grp_topo_b", now_utc=_NOW + timedelta(seconds=10)
        )
    ).unwrap() == 1
    rows = await adapter.list_by_group("ig_grp_topo_b")
    assert rows[0].record_lifecycle_state == EntityRecordLifecycleState.DELETED.value
