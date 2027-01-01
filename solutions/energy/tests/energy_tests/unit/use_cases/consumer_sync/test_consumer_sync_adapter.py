"""Unit tests for ConsumerSyncAdapter PII masking, field projection, and group operations."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from energy.use_cases.consumer_sync.adapter import ConsumerSyncAdapter
from entity_map.domain import GemOperation
from entity_sync import EntityCrudInboundCommand, PiiMaskers

from ....in_memory_consumer_repo import InMemoryConsumerRepo

_NOW = datetime(2027, 1, 1, 10, 0, tzinfo=UTC)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_consumer_adapter_upserts_inbound_masks_pii_fail_closed() -> None:
    repo = InMemoryConsumerRepo()
    adapter = ConsumerSyncAdapter(repo)
    assert adapter.entity_type == "CONSUMER"
    assert adapter.contains_pii is True

    cmd = EntityCrudInboundCommand(
        entity_type="CONSUMER",
        connection_id="conn_sap",
        app_slug="sap_isu",
        external_entity="Consumer",
        external_id="SAP-BP-1",
        natural_key="ACC-001",
        operation=GemOperation.CREATE,
        payload={
            "account_number": "ACC-001",
            "full_name": "Priya Nair",
            "email": "priya@utility.test",
            "phone": "+919876543210",
            "sanctioned_load_kw": "5.5",
        },
        source_updated_at_utc=_NOW,
        trace_id="ig_trc_c1",
    )

    projected = adapter.project_inbound_fields(cmd)
    assert projected.is_ok
    assert projected.unwrap()["full_name"] == "Priya Nair"

    saved = (
        await adapter.upsert_inbound(cmd, group_id="ig_grp_c1", now_utc=_NOW, existing_id=None)
    ).unwrap()
    assert saved.natural_key == "ACC-001"
    assert await adapter.find_group_id_by_natural_key("ACC-001") == "ig_grp_c1"

    # Fail-closed masking when maskers=None
    masked_default = adapter.serialize_app_row(saved, masked=True, maskers=None)
    assert masked_default.fields["full_name"] == "***"
    assert masked_default.fields["email"] == "***"
    assert masked_default.fields["phone"] == "***"

    # Explicit maskers injected from http_api
    maskers = PiiMaskers(
        mask_name=lambda v: f"{v[:1]}***",
        mask_email=lambda v: "p***@utility.test" if v else None,
        mask_phone=lambda v: "***3210" if v else None,
        mask_address=lambda v: "*** Street" if v else None,
    )
    masked_custom = adapter.serialize_app_row(saved, masked=True, maskers=maskers)
    assert masked_custom.fields["full_name"] == "P***"
    assert masked_custom.fields["email"] == "p***@utility.test"
    assert masked_custom.fields["phone"] == "***3210"

    unmasked = adapter.serialize_app_row(saved, masked=False)
    assert unmasked.fields["full_name"] == "Priya Nair"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_consumer_adapter_reassigns_tombstones_group() -> None:
    repo = InMemoryConsumerRepo()
    adapter = ConsumerSyncAdapter(repo)
    cmd = EntityCrudInboundCommand(
        entity_type="CONSUMER",
        connection_id="conn_sap",
        app_slug="sap_isu",
        external_entity="Consumer",
        external_id="SAP-BP-2",
        natural_key="ACC-002",
        operation=GemOperation.CREATE,
        payload={"account_number": "ACC-002", "full_name": "Arjun Mehta"},
        source_updated_at_utc=_NOW,
        trace_id="ig_trc_c2",
    )
    await adapter.upsert_inbound(cmd, group_id="ig_grp_old", now_utc=_NOW, existing_id=None)

    moved = (
        await adapter.reassign_group(
            from_group_id="ig_grp_old", to_group_id="ig_grp_new", now_utc=_NOW
        )
    ).unwrap()
    assert moved == 1
    assert len(await adapter.list_by_group("ig_grp_new")) == 1

    deleted = (await adapter.tombstone_by_group(group_id="ig_grp_new", now_utc=_NOW)).unwrap()
    assert deleted == 1
    rows = await adapter.list_by_group("ig_grp_new")
    assert rows[0].record_lifecycle_state == "DELETED"
