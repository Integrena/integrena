"""Pure unit tests for EntitySyncRoute, route-projected hashing, and 2-way conflict policies."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from entity_map import (
    ConflictPolicy,
    ConflictResolutionDecision,
    EntitySyncDispatchMode,
    EntitySyncRoute,
    GemOperation,
    SyncDirection,
    compute_route_projected_hash,
    evaluate_sync_conflict,
)
from entity_map.testing import InMemoryEntitySyncRouteRepository
from seedwork import JsonDict

_NOW = datetime(2026, 12, 31, 12, 0, tzinfo=UTC)


@pytest.mark.unit
def test_route_projected_hash_prevents_partial_field_echo_loop() -> None:
    sap_payload: JsonDict = {
        "ca_number": "CA-100234",
        "full_name": "Ramesh Kumar",
        "phone": "  +919999988888  ",
        "email": "ramesh@example.com",
        "tariff_category": "LT-DOMESTIC",
        "sanctioned_load_kw": 5,
    }
    portal_payload: JsonDict = {
        "phone": "+919999988888",
        "email": "ramesh@example.com",
    }
    synced_fields = ("phone", "email")
    assert compute_route_projected_hash(sap_payload, synced_fields) == compute_route_projected_hash(
        portal_payload, synced_fields
    )


@pytest.mark.unit
def test_conflict_policy_field_ownership_respects_field_owners() -> None:
    result = evaluate_sync_conflict(
        policy=ConflictPolicy.FIELD_OWNERSHIP,
        incoming_fields={"phone": "+919999988888", "tariff_category": "HT-COMMERCIAL"},
        existing_fields={"phone": "+919876543210", "tariff_category": "LT-DOMESTIC"},
        incoming_event_at_utc=_NOW,
        existing_event_at_utc=_NOW - timedelta(seconds=5),
        incoming_is_primary=False,
        field_owners={"phone": "conn_portal", "tariff_category": "conn_sap"},
        incoming_connection_id="conn_portal",
    )
    assert result.decision is ConflictResolutionDecision.APPLY_INCOMING
    assert result.winning_fields == {
        "phone": "+919999988888",
        "tariff_category": "LT-DOMESTIC",
    }
    assert result.conflicting_fields == ("tariff_category",)


@pytest.mark.unit
def test_conflict_policy_last_write_wins_drops_stale_event() -> None:
    stale = evaluate_sync_conflict(
        policy=ConflictPolicy.LAST_WRITE_WINS,
        incoming_fields={"phone": "+911111111111"},
        existing_fields={"phone": "+919999988888"},
        incoming_event_at_utc=_NOW - timedelta(seconds=30),
        existing_event_at_utc=_NOW,
        incoming_is_primary=False,
    )
    assert stale.decision is ConflictResolutionDecision.KEEP_EXISTING
    assert stale.winning_fields == {"phone": "+919999988888"}


@pytest.mark.unit
def test_conflict_policy_manual_queue_flags_conflicting_fields() -> None:
    flagged = evaluate_sync_conflict(
        policy=ConflictPolicy.MANUAL_CONFLICT_QUEUE,
        incoming_fields={"phone": "+919999988888"},
        existing_fields={"phone": "+919876543210"},
        incoming_event_at_utc=_NOW,
        existing_event_at_utc=_NOW,
        incoming_is_primary=False,
    )
    assert flagged.decision is ConflictResolutionDecision.FLAG_CONFLICT
    assert flagged.conflicting_fields == ("phone",)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_two_way_entity_sync_route_resolves_both_directions() -> None:
    route = EntitySyncRoute.create(
        name="Consumer Sync · SAP IS-U ↔ Consumer Portal",
        entity_type="consumer",
        source_connection_id="conn_sap",
        target_connection_id="conn_portal",
        sync_direction=SyncDirection.TWO_WAY,
        allowed_operations=(GemOperation.CREATE, GemOperation.UPDATE),
        synced_fields=("phone", "email"),
        field_owners={"phone": "conn_portal", "email": "conn_portal"},
        conflict_policy=ConflictPolicy.FIELD_OWNERSHIP,
        dispatch_mode=EntitySyncDispatchMode.FAST_STREAM,
        now_utc=_NOW,
    ).unwrap()

    assert route.resolve_target_for("conn_sap") == "conn_portal"
    assert route.resolve_target_for("conn_portal") == "conn_sap"
    assert route.resolve_target_for("conn_oms") is None
    assert route.allows_operation(GemOperation.UPDATE) is True
    assert route.allows_operation(GemOperation.DELETE) is False

    repo = InMemoryEntitySyncRouteRepository()
    saved = (await repo.upsert_route(route)).unwrap()
    from_portal = await repo.list_routes_for_source(
        entity_type="CONSUMER", source_connection_id="conn_portal"
    )
    assert [r.id for r in from_portal] == [saved.id]

    paused = (
        await repo.set_enabled(
            route_id=saved.id, is_enabled=False, updated_at_utc=_NOW + timedelta(minutes=1)
        )
    ).unwrap()
    assert paused.is_enabled is False
    assert (
        await repo.list_routes_for_source(
            entity_type="CONSUMER", source_connection_id="conn_portal"
        )
    ) == []
