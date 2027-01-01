"""Unit tests for ServiceOrderSyncAdapter parent ServicePoint link and CRUD mapping."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import cast

import pytest

from energy.domain.models import ServiceOrderRepositoryPort
from energy.use_cases.service_order_sync.adapter import ServiceOrderSyncAdapter
from entity_map.domain import GemOperation
from entity_sync import EntityCrudInboundCommand

from ..workflows._fakes import InMemoryServiceOrderRepo

_NOW = datetime(2027, 1, 1, 10, 0, tzinfo=UTC)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_service_order_adapter_persists_inbound_extracts_parent_ref() -> None:
    repo = InMemoryServiceOrderRepo()
    adapter = ServiceOrderSyncAdapter(cast(ServiceOrderRepositoryPort, repo))
    assert adapter.entity_type == "SERVICE_ORDER"
    assert adapter.contains_pii is False

    cmd = EntityCrudInboundCommand(
        entity_type="SERVICE_ORDER",
        connection_id="conn_sap",
        app_slug="sap_isu",
        external_entity="ServiceOrder",
        external_id="SAP-SO-10",
        natural_key="SO-2027-001",
        operation=GemOperation.CREATE,
        payload={
            "external_order_id": "SO-2027-001",
            "service_point_id": "SP-777",
            "order_type": "MOVE_IN",
            "status": "OPEN",
        },
        source_updated_at_utc=_NOW,
        trace_id="ig_trc_so1",
    )
    saved = (
        await adapter.upsert_inbound(cmd, group_id="ig_grp_so1", now_utc=_NOW, existing_id=None)
    ).unwrap()
    assert saved.natural_key == "SO-2027-001"
    assert saved.parent_ref is not None
    assert saved.parent_ref.entity_type == "SERVICE_POINT"
    assert saved.parent_ref.natural_key == "SP-777"

    row = adapter.serialize_app_row(saved, masked=True)
    assert row.fields["external_order_id"] == "SO-2027-001"
    assert row.fields["order_type"] == "MOVE_IN"
