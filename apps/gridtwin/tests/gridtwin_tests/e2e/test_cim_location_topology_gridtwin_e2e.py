"""Live GridTwin 4-App E2E tests for CIM Premise -> ServicePoint -> GridTopology sync chain."""

from __future__ import annotations

from datetime import timedelta

import pytest

from energy.domain.models import EnergyEntity
from entity_map import GemOperation, GemSyncStatus
from entity_sync import EntitySyncErrorCode

from ._cim_sync_harness import (
    GIS_CONN_ID,
    SAP_CONN_ID,
    build_gridtwin_cim_sync_harness,
)
from ._entity_sync_fakes import FIXED_NOW


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_gridtwin_premise_syncs_live_sap_to_mdm_oms() -> None:
    """Premise CREATE + UPDATE in SAP IS-U syncs live over HTTP to Oracle MDM and OMS."""
    h = await build_gridtwin_cim_sync_harness()
    try:
        await h.push_inbound_and_deliver(
            {
                "entity_type": EnergyEntity.PREMISE.value,
                "connection_id": SAP_CONN_ID,
                "app_slug": "sap_isu",
                "external_entity": "Premise",
                "external_id": "SAP-PRM-101",
                "operation": GemOperation.CREATE.value,
                "natural_key": "PRM-CIM-101",
                "payload": {
                    "premise_code": "PRM-CIM-101",
                    "street_address": "100 Substation Rd",
                    "city": "Austin",
                    "state_region": "TX",
                    "postal_code": "78701",
                },
                "trace_id": "ig_trc_cim_prm_create",
                "source_updated_at_utc": FIXED_NOW.isoformat(),
                "is_primary": True,
            }
        )
        assert len(h.mdm_premise_store.records) == 1
        assert len(h.oms_premise_store.records) == 1
        mdm_id, mdm_rec = next(iter(h.mdm_premise_store.records.items()))
        oms_id, _ = next(iter(h.oms_premise_store.records.items()))
        assert mdm_rec["city"] == "Austin"

        h.clock_now[0] = FIXED_NOW + timedelta(minutes=2)
        await h.push_inbound_and_deliver(
            {
                "entity_type": EnergyEntity.PREMISE.value,
                "connection_id": SAP_CONN_ID,
                "app_slug": "sap_isu",
                "external_entity": "Premise",
                "external_id": "SAP-PRM-101",
                "operation": GemOperation.UPDATE.value,
                "natural_key": "PRM-CIM-101",
                "payload": {
                    "premise_code": "PRM-CIM-101",
                    "street_address": "100 Substation Rd Suite B",
                    "city": "Round Rock",
                    "state_region": "TX",
                    "postal_code": "78664",
                },
                "trace_id": "ig_trc_cim_prm_update",
                "source_updated_at_utc": h.clock_now[0].isoformat(),
                "is_primary": True,
            }
        )
        assert h.mdm_premise_store.records[mdm_id]["city"] == "Round Rock"
        assert h.oms_premise_store.records[oms_id]["city"] == "Round Rock"
    finally:
        await h.aclose()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_gridtwin_service_point_blocks_missing_premise_heals_after_premise_sync() -> None:
    """ServicePoint fails cleanly when parent Premise is unmapped, then heals on replay."""
    h = await build_gridtwin_cim_sync_harness()
    try:
        await h.push_inbound_and_deliver(
            {
                "entity_type": EnergyEntity.SERVICE_POINT.value,
                "connection_id": SAP_CONN_ID,
                "app_slug": "sap_isu",
                "external_entity": "ServicePoint",
                "external_id": "SAP-SP-201",
                "operation": GemOperation.CREATE.value,
                "natural_key": "SP-CIM-201",
                "payload": {
                    "service_point_code": "SP-CIM-201",
                    "premise_code": "PRM-CIM-201",
                    "commodity_type": "ELECTRIC",
                    "lifecycle_status": "ENERGIZED",
                },
                "trace_id": "ig_trc_cim_sp_miss",
                "source_updated_at_utc": FIXED_NOW.isoformat(),
                "is_primary": True,
            }
        )
        assert len(h.mdm_sp_store.records) == 0
        failed = await h.gem.list_by_sync_status(
            sync_statuses=(GemSyncStatus.FAILED,), entity_type=EnergyEntity.SERVICE_POINT.value
        )
        assert len(failed) == 2
        assert all(
            r.last_error_code == EntitySyncErrorCode.PARENT_ENTITY_NOT_SYNCED.value for r in failed
        )
        sp_intents = list(h.topic_queue.all_intents)

        # Now sync parent Premise live through the exact same engine
        h.clock_now[0] = FIXED_NOW + timedelta(minutes=1)
        await h.push_inbound_and_deliver(
            {
                "entity_type": EnergyEntity.PREMISE.value,
                "connection_id": SAP_CONN_ID,
                "app_slug": "sap_isu",
                "external_entity": "Premise",
                "external_id": "SAP-PRM-201",
                "operation": GemOperation.CREATE.value,
                "natural_key": "PRM-CIM-201",
                "payload": {"premise_code": "PRM-CIM-201", "city": "Dallas"},
                "trace_id": "ig_trc_cim_prm_201",
                "source_updated_at_utc": h.clock_now[0].isoformat(),
                "is_primary": True,
            }
        )
        mdm_prm_id = next(iter(h.mdm_premise_store.records.keys()))
        oms_prm_id = next(iter(h.oms_premise_store.records.keys()))

        for intent in sp_intents:
            outcome = await h.outbound_processor.dispatch_intent(intent)
            assert outcome.status is GemSyncStatus.SYNCED
        assert len(h.mdm_sp_store.records) == 1
        assert len(h.oms_sp_store.records) == 1
        _, mdm_sp = next(iter(h.mdm_sp_store.records.items()))
        _, oms_sp = next(iter(h.oms_sp_store.records.items()))
        assert mdm_sp["premise_external_id"] == mdm_prm_id
        assert oms_sp["premise_external_id"] == oms_prm_id
    finally:
        await h.aclose()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_gridtwin_grid_topology_syncs_gis_to_oms_mdm_with_parent_sp() -> None:
    """Esri GIS GridTopology resolves parent ServicePoint external IDs and propagates feeder tie."""
    h = await build_gridtwin_cim_sync_harness()
    try:
        # 1. Sync parent ServicePoint (without premise) SAP -> MDM & OMS
        await h.push_inbound_and_deliver(
            {
                "entity_type": EnergyEntity.SERVICE_POINT.value,
                "connection_id": SAP_CONN_ID,
                "app_slug": "sap_isu",
                "external_entity": "ServicePoint",
                "external_id": "SAP-SP-301",
                "operation": GemOperation.CREATE.value,
                "natural_key": "SP-CIM-301",
                "payload": {
                    "service_point_code": "SP-CIM-301",
                    "commodity_type": "ELECTRIC",
                    "lifecycle_status": "ENERGIZED",
                },
                "trace_id": "ig_trc_cim_sp_301",
                "source_updated_at_utc": FIXED_NOW.isoformat(),
                "is_primary": True,
            }
        )
        mdm_sp_id = next(iter(h.mdm_sp_store.records.keys()))
        oms_sp_id = next(iter(h.oms_sp_store.records.keys()))

        # 2. Esri GIS publishes GridTopology for SP-CIM-301 -> 1-way sync to MDM & OMS
        h.clock_now[0] = FIXED_NOW + timedelta(minutes=1)
        await h.push_inbound_and_deliver(
            {
                "entity_type": EnergyEntity.GRID_TOPOLOGY.value,
                "connection_id": GIS_CONN_ID,
                "app_slug": "esri",
                "external_entity": "GridTopology",
                "external_id": "GIS-TOPO-301",
                "operation": GemOperation.CREATE.value,
                "natural_key": "SP-CIM-301",
                "payload": {
                    "service_point_code": "SP-CIM-301",
                    "substation_id": "SUB-EAST-01",
                    "feeder_id": "FDR-09A",
                    "transformer_id": "TX-501",
                },
                "trace_id": "ig_trc_cim_topo_create",
                "source_updated_at_utc": h.clock_now[0].isoformat(),
                "is_primary": True,
            }
        )
        assert len(h.mdm_topo_store.records) == 1
        assert len(h.oms_topo_store.records) == 1
        mdm_topo_id, mdm_topo = next(iter(h.mdm_topo_store.records.items()))
        oms_topo_id, oms_topo = next(iter(h.oms_topo_store.records.items()))
        assert mdm_topo["service_point_external_id"] == mdm_sp_id
        assert oms_topo["service_point_external_id"] == oms_sp_id
        assert oms_topo["feeder_id"] == "FDR-09A"

        # 3. Feeder reconfiguration in GIS propagates PATCH to OMS & MDM
        h.clock_now[0] = FIXED_NOW + timedelta(minutes=5)
        await h.push_inbound_and_deliver(
            {
                "entity_type": EnergyEntity.GRID_TOPOLOGY.value,
                "connection_id": GIS_CONN_ID,
                "app_slug": "esri",
                "external_entity": "GridTopology",
                "external_id": "GIS-TOPO-301",
                "operation": GemOperation.UPDATE.value,
                "natural_key": "SP-CIM-301",
                "payload": {
                    "service_point_code": "SP-CIM-301",
                    "substation_id": "SUB-EAST-01",
                    "feeder_id": "FDR-14B",
                    "transformer_id": "TX-501",
                },
                "trace_id": "ig_trc_cim_topo_retie",
                "source_updated_at_utc": h.clock_now[0].isoformat(),
                "is_primary": True,
            }
        )
        assert h.mdm_topo_store.records[mdm_topo_id]["feeder_id"] == "FDR-14B"
        assert h.oms_topo_store.records[oms_topo_id]["feeder_id"] == "FDR-14B"
    finally:
        await h.aclose()
