"""Unit tests for WorkOrderSyncAdapter parent ServicePoint link and completion timestamps."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import cast

import pytest

from energy.domain.models import WorkOrderRepositoryPort
from energy.use_cases.work_order_sync.adapter import WorkOrderSyncAdapter
from entity_map.domain import GemOperation
from entity_sync import EntityCrudInboundCommand

from ..workflows._fakes import InMemoryWorkOrderRepo

_NOW = datetime(2027, 1, 1, 10, 0, tzinfo=UTC)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_work_order_adapter_persists_completed_order_with_parent_ref() -> None:
    repo = InMemoryWorkOrderRepo()
    adapter = WorkOrderSyncAdapter(cast(WorkOrderRepositoryPort, repo))
    assert adapter.entity_type == "WORK_ORDER"
    assert adapter.contains_pii is False

    cmd = EntityCrudInboundCommand(
        entity_type="WORK_ORDER",
        connection_id="conn_maximo",
        app_slug="maximo",
        external_entity="WorkOrder",
        external_id="MAX-WO-42",
        natural_key="WO-2027-042",
        operation=GemOperation.CREATE,
        payload={
            "external_work_order_id": "WO-2027-042",
            "service_point_id": "SP-888",
            "work_type": "METER_REPLACEMENT",
            "status": "COMPLETED",
            "priority": "HIGH",
            "assigned_crew": "CREW-SOUTH-4",
        },
        source_updated_at_utc=_NOW,
        trace_id="ig_trc_wo1",
    )
    saved = (
        await adapter.upsert_inbound(cmd, group_id="ig_grp_wo1", now_utc=_NOW, existing_id=None)
    ).unwrap()
    assert saved.natural_key == "WO-2027-042"
    assert saved.lifecycle_status == "COMPLETED"
    assert saved.parent_ref is not None
    assert saved.parent_ref.entity_type == "SERVICE_POINT"
    assert saved.parent_ref.natural_key == "SP-888"

    row = adapter.serialize_app_row(saved, masked=False)
    assert row.fields["priority"] == "3"
    assert row.fields["assigned_crew"] == "CREW-SOUTH-4"
