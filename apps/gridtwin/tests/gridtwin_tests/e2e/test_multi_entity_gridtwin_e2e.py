"""Live GridTwin 4-App E2E tests for MeterAsset (SCD-2), ServiceOrder, and WorkOrder sync."""

from __future__ import annotations

from datetime import timedelta

import pytest

from energy.domain.models import EnergyEntity
from entity_map import GemOperation, GemSyncStatus, GlobalEntityMapEntry
from entity_sync import EntitySyncErrorCode

from ._entity_sync_fakes import FIXED_NOW
from ._entity_sync_harness import (
    MDM_CONN_ID,
    OMS_CONN_ID,
    SAP_CONN_ID,
    build_gridtwin_entity_sync_harness,
)


async def _seed_service_point_gem(gem: object, *, sp_code: str, mdm_ext: str, oms_ext: str) -> None:
    from entity_map.testing import InMemoryGlobalEntityMapRepository

    assert isinstance(gem, InMemoryGlobalEntityMapRepository)
    grp_id = f"ig_grp_sp_{sp_code}"
    for conn_id, sys_name, ext_id in (
        (SAP_CONN_ID, "sap_isu", f"SAP-{sp_code}"),
        (MDM_CONN_ID, "oracle_mdm", mdm_ext),
        (OMS_CONN_ID, "oms", oms_ext),
    ):
        await gem.upsert(
            GlobalEntityMapEntry.create(
                group_id=grp_id,
                entity_type=EnergyEntity.SERVICE_POINT.value,
                canonical_row_id=f"ig_sp_{conn_id}_{sp_code}",
                connection_id=conn_id,
                external_system=sys_name,
                external_entity="ServicePoint",
                external_id=ext_id,
                natural_key=sp_code,
                sync_status=GemSyncStatus.SYNCED,
                now_utc=FIXED_NOW,
            ).unwrap()
        )


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_gridtwin_meter_asset_scd2_syncs_across_mdm_oms_with_parent_sp() -> None:
    """MeterAsset CREATE + SCD-2 UPDATE in SAP IS-U syncs live over HTTP to Oracle MDM & OMS."""
    h = await build_gridtwin_entity_sync_harness()
    try:
        await _seed_service_point_gem(
            h.gem, sp_code="SP-GT-100", mdm_ext="MDM-SP-100", oms_ext="OMS-SP-100"
        )
        await h.push_inbound_and_deliver(
            {
                "entity_type": EnergyEntity.METER_ASSET.value,
                "connection_id": SAP_CONN_ID,
                "app_slug": "sap_isu",
                "external_entity": "MeterAsset",
                "external_id": "SAP-MTR-501",
                "operation": GemOperation.CREATE.value,
                "natural_key": "MTR-GT-501",
                "payload": {
                    "meter_serial": "MTR-GT-501",
                    "service_point_code": "SP-GT-100",
                    "manufacturer": "Landis+Gyr",
                    "multiplier": "1.0",
                    "lifecycle_status": "INSTALLED",
                },
                "trace_id": "ig_trc_gt_mtr_create",
                "source_updated_at_utc": FIXED_NOW.isoformat(),
                "is_primary": True,
            }
        )

        assert len(h.mdm_meter_store.records) == 1
        assert len(h.oms_meter_store.records) == 1
        mdm_id, mdm_rec = next(iter(h.mdm_meter_store.records.items()))
        oms_id, oms_rec = next(iter(h.oms_meter_store.records.items()))
        assert mdm_rec["service_point_external_id"] == "MDM-SP-100"
        assert oms_rec["service_point_external_id"] == "OMS-SP-100"

        # SCD-2 status transition INSTALLED -> ENERGIZED propagates live HTTP PATCH
        h.clock_now[0] = FIXED_NOW + timedelta(minutes=2)
        await h.push_inbound_and_deliver(
            {
                "entity_type": EnergyEntity.METER_ASSET.value,
                "connection_id": SAP_CONN_ID,
                "app_slug": "sap_isu",
                "external_entity": "MeterAsset",
                "external_id": "SAP-MTR-501",
                "operation": GemOperation.UPDATE.value,
                "natural_key": "MTR-GT-501",
                "payload": {
                    "meter_serial": "MTR-GT-501",
                    "service_point_code": "SP-GT-100",
                    "manufacturer": "Landis+Gyr",
                    "multiplier": "1.0",
                    "lifecycle_status": "ENERGIZED",
                },
                "trace_id": "ig_trc_gt_mtr_update",
                "source_updated_at_utc": h.clock_now[0].isoformat(),
                "is_primary": True,
            }
        )
        assert h.mdm_meter_store.records[mdm_id]["lifecycle_status"] == "ENERGIZED"
        assert h.oms_meter_store.records[oms_id]["lifecycle_status"] == "ENERGIZED"
    finally:
        await h.aclose()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_gridtwin_service_order_blocks_missing_parent_heals_after_sp_sync() -> None:
    """ServiceOrder fails cleanly when parent ServicePoint is unmapped, then heals on replay."""
    h = await build_gridtwin_entity_sync_harness()
    try:
        await h.push_inbound_and_deliver(
            {
                "entity_type": EnergyEntity.SERVICE_ORDER.value,
                "connection_id": SAP_CONN_ID,
                "app_slug": "sap_isu",
                "external_entity": "ServiceOrder",
                "external_id": "SAP-SO-701",
                "operation": GemOperation.CREATE.value,
                "natural_key": "SO-GT-701",
                "payload": {
                    "external_order_id": "SO-GT-701",
                    "service_point_id": "SP-MISSING-701",
                    "order_type": "MOVE_IN",
                    "status": "OPEN",
                },
                "trace_id": "ig_trc_gt_so_parent_miss",
                "source_updated_at_utc": FIXED_NOW.isoformat(),
                "is_primary": True,
            }
        )
        assert len(h.mdm_service_order_store.records) == 0
        failed = await h.gem.list_by_sync_status(
            sync_statuses=(GemSyncStatus.FAILED,), entity_type=EnergyEntity.SERVICE_ORDER.value
        )
        assert len(failed) == 2
        assert all(
            row.last_error_code == EntitySyncErrorCode.PARENT_ENTITY_NOT_SYNCED.value
            for row in failed
        )

        # Parent ServicePoint lands in GEM -> replay heals both MDM and OMS!
        await _seed_service_point_gem(
            h.gem, sp_code="SP-MISSING-701", mdm_ext="MDM-SP-701", oms_ext="OMS-SP-701"
        )
        for intent in list(h.topic_queue.all_intents):
            outcome = await h.outbound_processor.dispatch_intent(intent)
            assert outcome.status is GemSyncStatus.SYNCED
        assert len(h.mdm_service_order_store.records) == 1
        assert len(h.oms_service_order_store.records) == 1
        _, mdm_so = next(iter(h.mdm_service_order_store.records.items()))
        assert mdm_so["service_point_external_id"] == "MDM-SP-701"
    finally:
        await h.aclose()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_gridtwin_work_order_syncs_two_way_between_sap_oms() -> None:
    """WorkOrder created in SAP IS-U syncs to OMS with parent ServicePoint, then completes back."""
    h = await build_gridtwin_entity_sync_harness()
    try:
        await _seed_service_point_gem(
            h.gem, sp_code="SP-GT-801", mdm_ext="MDM-SP-801", oms_ext="OMS-SP-801"
        )
        h.sap_work_order_store.records["SAP-WO-801"] = {
            "external_work_order_id": "WO-GT-801",
            "service_point_id": "SP-GT-801",
            "work_type": "METER_REPLACEMENT",
            "status": "OPEN",
            "priority": "3",
        }
        await h.push_inbound_and_deliver(
            {
                "entity_type": EnergyEntity.WORK_ORDER.value,
                "connection_id": SAP_CONN_ID,
                "app_slug": "sap_isu",
                "external_entity": "WorkOrder",
                "external_id": "SAP-WO-801",
                "operation": GemOperation.CREATE.value,
                "natural_key": "WO-GT-801",
                "payload": h.sap_work_order_store.records["SAP-WO-801"],
                "trace_id": "ig_trc_gt_wo_create",
                "source_updated_at_utc": FIXED_NOW.isoformat(),
                "is_primary": True,
            }
        )
        assert len(h.oms_work_order_store.records) == 1
        oms_wo_id, oms_wo = next(iter(h.oms_work_order_store.records.items()))
        assert oms_wo["service_point_external_id"] == "OMS-SP-801"

        # Crew completes WorkOrder in OMS -> syncs back to SAP IS-U via live HTTP PATCH
        h.clock_now[0] = FIXED_NOW + timedelta(minutes=15)
        await h.push_inbound_and_deliver(
            {
                "entity_type": EnergyEntity.WORK_ORDER.value,
                "connection_id": OMS_CONN_ID,
                "app_slug": "oms",
                "external_entity": "WorkOrder",
                "external_id": oms_wo_id,
                "operation": GemOperation.UPDATE.value,
                "natural_key": "WO-GT-801",
                "payload": {
                    "external_work_order_id": "WO-GT-801",
                    "service_point_id": "SP-GT-801",
                    "work_type": "METER_REPLACEMENT",
                    "status": "COMPLETED",
                    "priority": "3",
                },
                "trace_id": "ig_trc_gt_wo_complete",
                "source_updated_at_utc": h.clock_now[0].isoformat(),
                "is_primary": False,
            }
        )
        assert h.sap_work_order_store.records["SAP-WO-801"]["status"] == "COMPLETED"
    finally:
        await h.aclose()
