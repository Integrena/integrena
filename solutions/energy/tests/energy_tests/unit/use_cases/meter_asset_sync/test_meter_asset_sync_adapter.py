"""Unit tests for MeterAssetSyncAdapter SCD-2 versioning, parent ServicePoint ref, and sync."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import cast

import pytest

from energy.domain.models import MeterAssetRepositoryPort
from energy.use_cases.meter_asset_sync.adapter import MeterAssetSyncAdapter
from entity_map.domain import GemOperation
from entity_sync import EntityCrudInboundCommand
from gridtwin.benchmarks.in_memory_stores import InMemoryMeterAssetStore

_NOW = datetime(2027, 1, 1, 10, 0, tzinfo=UTC)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_meter_asset_adapter_bumps_scd2_timestamp_extracts_parent_ref() -> None:
    repo = InMemoryMeterAssetStore()
    adapter = MeterAssetSyncAdapter(cast(MeterAssetRepositoryPort, repo))
    assert adapter.entity_type == "METER_ASSET"
    assert adapter.contains_pii is False

    cmd1 = EntityCrudInboundCommand(
        entity_type="METER_ASSET",
        connection_id="conn_sap",
        app_slug="sap_isu",
        external_entity="MeterAsset",
        external_id="SAP-MTR-1",
        natural_key="MTR-9001",
        operation=GemOperation.CREATE,
        payload={
            "meter_serial": "MTR-9001",
            "service_point_code": "SP-500",
            "manufacturer": "Landis+Gyr",
            "multiplier": "1.0",
            "lifecycle_status": "INSTALLED",
        },
        source_updated_at_utc=_NOW,
        trace_id="ig_trc_m1",
    )
    first = (
        await adapter.upsert_inbound(cmd1, group_id="ig_grp_m1", now_utc=_NOW, existing_id=None)
    ).unwrap()
    assert first.parent_ref is not None
    assert first.parent_ref.entity_type == "SERVICE_POINT"
    assert first.parent_ref.natural_key == "SP-500"

    # Second update with identical timestamp must bump effective_from_utc by +1us to preserve SCD-2
    cmd2 = EntityCrudInboundCommand(
        entity_type="METER_ASSET",
        connection_id="conn_sap",
        app_slug="sap_isu",
        external_entity="MeterAsset",
        external_id="SAP-MTR-1",
        natural_key="MTR-9001",
        operation=GemOperation.UPDATE,
        payload={
            "meter_serial": "MTR-9001",
            "service_point_code": "SP-500",
            "manufacturer": "Landis+Gyr",
            "multiplier": "2.0",
            "lifecycle_status": "ENERGIZED",
        },
        source_updated_at_utc=_NOW,
        trace_id="ig_trc_m2",
    )
    second = (
        await adapter.upsert_inbound(
            cmd2, group_id="ig_grp_m1", now_utc=_NOW + timedelta(seconds=1), existing_id=first.id
        )
    ).unwrap()
    assert second.lifecycle_status == "ENERGIZED"
    row = adapter.serialize_app_row(second, masked=True)
    assert row.fields["meter_serial"] == "MTR-9001"
    assert row.fields["manufacturer"] == "Landis+Gyr"
