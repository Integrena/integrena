"""Unit tests for ServicePointSyncAdapter parent Premise ref, lifecycle, and group ops."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from energy.domain.models import EnergyEntity, EntityRecordLifecycleState
from energy.use_cases.service_point_sync.adapter import ServicePointSyncAdapter
from entity_map.domain import GemOperation
from entity_sync import EntityCrudInboundCommand, EntitySyncOutboundIntent

from ..workflows._fakes import InMemoryServicePointRepo

_NOW = datetime(2027, 1, 1, 10, 0, tzinfo=UTC)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_service_point_adapter_extracts_optional_premise_parent_ref() -> None:
    repo = InMemoryServicePointRepo()
    adapter = ServicePointSyncAdapter(repo)
    assert adapter.entity_type == EnergyEntity.SERVICE_POINT.value
    assert adapter.natural_key_field == "service_point_code"
    assert adapter.contains_pii is False
    assert adapter.extract_parent_ref({"service_point_code": "SP-NO-PRM"}) is None

    cmd = EntityCrudInboundCommand(
        entity_type=EnergyEntity.SERVICE_POINT.value,
        connection_id="conn_sap",
        app_slug="sap_isu",
        external_entity="ServicePoint",
        external_id="SAP-SP-300",
        natural_key="SP-300",
        operation=GemOperation.CREATE,
        payload={
            "service_point_code": "SP-300",
            "premise_code": "PRM-100",
            "account_number": "ACCT-300",
            "commodity_type": "ELECTRIC",
            "voltage_level": "120/240V",
            "service_class": "RESIDENTIAL",
            "lifecycle_status": "ENERGIZED",
        },
        source_updated_at_utc=_NOW,
        trace_id="ig_trc_sp_1",
        is_primary=True,
    )
    saved = (
        await adapter.upsert_inbound(cmd, group_id="ig_grp_sp_1", now_utc=_NOW, existing_id=None)
    ).unwrap()
    assert saved.parent_ref is not None
    assert saved.parent_ref.entity_type == EnergyEntity.PREMISE.value
    assert saved.parent_ref.natural_key == "PRM-100"
    assert saved.parent_ref.target_field_name == "premise_external_id"
    assert await adapter.find_group_id_by_natural_key("SP-300") == "ig_grp_sp_1"

    dto = adapter.serialize_app_row(saved, masked=True)
    assert dto.fields["service_point_code"] == "SP-300"
    assert dto.fields["premise_code"] == "PRM-100"
    assert dto.fields["commodity_type"] == "ELECTRIC"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_service_point_adapter_delete_retires_lifecycle_status() -> None:
    adapter = ServicePointSyncAdapter(InMemoryServicePointRepo())
    cmd = EntityCrudInboundCommand(
        entity_type=EnergyEntity.SERVICE_POINT.value,
        connection_id="conn_sap",
        app_slug="sap_isu",
        external_entity="ServicePoint",
        external_id="SAP-SP-DEL",
        natural_key="SP-DEL",
        operation=GemOperation.DELETE,
        payload={"service_point_code": "SP-DEL", "commodity_type": "GAS"},
        source_updated_at_utc=_NOW,
        trace_id="ig_trc_sp_del",
    )
    projected = adapter.project_inbound_fields(cmd).unwrap()
    assert projected["lifecycle_status"] == "RETIRED"
    assert projected["commodity_type"] == "GAS"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_service_point_adapter_outbound_upsert_reassign_tombstone() -> None:
    repo = InMemoryServicePointRepo()
    adapter = ServicePointSyncAdapter(repo)
    intent = EntitySyncOutboundIntent.create(
        intent_id="ig_int_sp_1",
        route_id="ig_rte_sp_1",
        origin_trace_id="ig_trc_sp_out",
        projected_hash="hash_sp_1",
        entity_type=EnergyEntity.SERVICE_POINT.value,
        group_id="ig_grp_sp_a",
        natural_key="SP-400",
        operation=GemOperation.CREATE,
        source_connection_id="conn_sap",
        target_connection_id="conn_oms",
        target_app_slug="oms",
        target_external_entity="ServicePoint",
        target_external_id=None,
        canonical_fields={
            "service_point_code": "SP-400",
            "premise_code": "PRM-400",
            "commodity_type": "ELECTRIC",
        },
        source_updated_at_utc=_NOW,
    )
    saved = (
        await adapter.upsert_outbound_target(
            intent, target_external_id="OMS-SP-400", existing_id=None, now_utc=_NOW
        )
    ).unwrap()
    assert saved.is_primary is False
    assert (
        await adapter.get_by_connection_external(connection_id="conn_oms", external_id="OMS-SP-400")
    ) is not None

    assert (
        await adapter.reassign_group(
            from_group_id="ig_grp_sp_a",
            to_group_id="ig_grp_sp_b",
            now_utc=_NOW + timedelta(seconds=5),
        )
    ).unwrap() == 1
    assert (
        await adapter.tombstone_by_group(
            group_id="ig_grp_sp_b", now_utc=_NOW + timedelta(seconds=10)
        )
    ).unwrap() == 1
    rows = await adapter.list_by_group("ig_grp_sp_b")
    assert rows[0].record_lifecycle_state == EntityRecordLifecycleState.DELETED.value
