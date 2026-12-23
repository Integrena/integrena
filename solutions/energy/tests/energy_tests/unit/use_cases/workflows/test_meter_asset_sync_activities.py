"""Unit tests for MeterAssetSyncActivities."""

from __future__ import annotations

import pytest
from temporalio.exceptions import ApplicationError

from energy.data.erp import ErpConnectorRegistry
from energy.domain.models import HesVendor
from energy.use_cases.master_data_sync.contracts.meter_asset_sync import (
    SyncMeterAssetActivityRequestDto,
)
from energy.use_cases.master_data_sync.meter_asset_sync_activities import MeterAssetSyncActivities

from ._fakes import FakeErpConnector, InMemoryMeterAssetRepo, make_meter_asset


@pytest.mark.unit
async def test_meter_asset_sync_activity_delivers_scd2_asset() -> None:
    asset = make_meter_asset("M-SYNC-1", HesVendor.LANDIS_GYR, "lg-1")
    erp = FakeErpConnector()
    acts = MeterAssetSyncActivities(
        meter_asset_repo=InMemoryMeterAssetRepo([asset]),
        erp_registry=ErpConnectorRegistry((erp,)),
    )
    res = await acts.sync_meter_asset(
        SyncMeterAssetActivityRequestDto(
            meter_serial="M-SYNC-1",
            target_system="sap_isu",
            idempotency_key="idem:mtr:1",
            correlation_id="corr-mtr-1",
            external_service_point_id="SAP-SP-1",
        )
    )
    assert res.external_entity_id == "SAP-MTR-M-SYNC-1"
    assert erp.synced_calls == [("METER_ASSET", "M-SYNC-1", "SAP-SP-1")]


@pytest.mark.unit
async def test_meter_asset_sync_activity_fails_non_retryable_when_missing() -> None:
    acts = MeterAssetSyncActivities(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        erp_registry=ErpConnectorRegistry((FakeErpConnector(),)),
    )
    with pytest.raises(ApplicationError) as exc:
        await acts.sync_meter_asset(
            SyncMeterAssetActivityRequestDto(
                meter_serial="M-MISSING",
                target_system="sap_isu",
                idempotency_key="idem:mtr:missing",
            )
        )
    assert exc.value.non_retryable
    assert exc.value.type == "ENTITY_NOT_FOUND"


@pytest.mark.unit
async def test_meter_asset_sync_activity_rejects_mismatched_target_system() -> None:
    acts = MeterAssetSyncActivities(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        erp_registry=ErpConnectorRegistry((FakeErpConnector(target_system="sap_isu"),)),
    )
    with pytest.raises(ApplicationError) as exc:
        await acts.sync_meter_asset(
            SyncMeterAssetActivityRequestDto(
                meter_serial="M-1",
                target_system="oracle_mdm",
                idempotency_key="idem:mtr:mismatch",
            )
        )
    assert exc.value.non_retryable
    assert exc.value.type == "UNSUPPORTED_TARGET_SYSTEM"
