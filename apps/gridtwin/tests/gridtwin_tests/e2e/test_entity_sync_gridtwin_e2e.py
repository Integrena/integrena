"""End-to-end GridTwin app-to-app Consumer 2-Way CRUD sync verification across 4 live apps."""

from __future__ import annotations

from datetime import timedelta

import pytest

from energy.domain.models import Consumer, EnergyEntity
from energy.use_cases.entity_sync.contracts import (
    EntityCrudInboundCommand,
    InboundSuppressionReason,
    InitialPushWorkflowInput,
)
from entity_map import GemLifecycleState, GemOperation, GemSyncStatus

from ._entity_sync_fakes import FIXED_NOW
from ._entity_sync_harness import (
    OMS_CONN_ID,
    PORTAL_CONN_ID,
    SAP_CONN_ID,
    build_gridtwin_entity_sync_harness,
)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_gridtwin_sap_create_fans_out_across_mdm_oms_portal() -> None:
    """New Connection in GridTwin SAP IS-U syncs via live HTTP POST to MDM, OMS, and Portal."""
    h = await build_gridtwin_entity_sync_harness()
    try:
        await h.push_inbound_and_deliver(
            {
                "connection_id": SAP_CONN_ID,
                "app_slug": "sap_isu",
                "external_entity": "Consumer",
                "external_id": "SAP-BP-9001",
                "operation": GemOperation.CREATE.value,
                "account_number": "CA-900100",
                "payload": {
                    "full_name": "Ananya Sharma",
                    "tariff_category": "LT-DOM",
                    "phone": "+91-9810011223",
                    "email": "ananya@discom.in",
                },
                "trace_id": "ig_trc_gt_create_1",
                "source_updated_at_utc": FIXED_NOW.isoformat(),
                "is_primary": True,
            }
        )

        # Every target GridTwin app physically received & persisted the Consumer over ASGI HTTP
        assert len(h.mdm_store.records) == 1
        assert len(h.oms_store.records) == 1
        assert len(h.portal_store.records) == 1
        mdm_id, mdm_fields = next(iter(h.mdm_store.records.items()))
        oms_id, _ = next(iter(h.oms_store.records.items()))
        portal_id, portal_fields = next(iter(h.portal_store.records.items()))
        assert mdm_id.startswith("MDM-ACC-")
        assert oms_id.startswith("OMS-CUST-")
        assert portal_id.startswith("PORTAL-U-")
        assert mdm_fields["full_name"] == "Ananya Sharma"
        assert portal_fields["phone"] == "+91-9810011223"

        # Trace & Idempotency-Key headers stamped on real wire requests
        assert (
            h.mdm_store.received_headers[0]["x-integrena-origin-trace-id"] == "ig_trc_gt_create_1"
        )
        assert h.mdm_store.received_headers[0]["idempotency-key"].startswith("ig_sync:")

        # Hub + GEM links all 4 real external IDs as SYNCED
        sap_gem = await h.gem.resolve_by_external(
            connection_id=SAP_CONN_ID, external_entity="Consumer", external_id="SAP-BP-9001"
        )
        assert sap_gem is not None
        group_rows = await h.gem.list_by_group(
            entity_type=EnergyEntity.CONSUMER.value, group_id=sap_gem.group_id
        )
        assert len(group_rows) == 4
        assert all(r.sync_status is GemSyncStatus.SYNCED for r in group_rows)
        assert {r.external_id for r in group_rows} == {"SAP-BP-9001", mdm_id, oms_id, portal_id}
    finally:
        await h.aclose()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_gridtwin_portal_two_way_update_syncs_sap_suppresses_echo() -> None:
    """2-way update from Portal patches SAP IS-U, protects SAP tariff_category, suppresses echo."""
    h = await build_gridtwin_entity_sync_harness()
    try:
        # Seed initial Consumer in GridTwin SAP IS-U & fan-out to Portal
        h.sap_store.records["SAP-BP-9002"] = {
            "account_number": "CA-900200",
            "full_name": "Ramesh Kulkarni",
            "tariff_category": "LT-DOM",
            "phone": "+91-9000000001",
        }
        await h.push_inbound_and_deliver(
            {
                "connection_id": SAP_CONN_ID,
                "app_slug": "sap_isu",
                "external_entity": "Consumer",
                "external_id": "SAP-BP-9002",
                "operation": GemOperation.CREATE.value,
                "account_number": "CA-900200",
                "payload": h.sap_store.records["SAP-BP-9002"],
                "trace_id": "ig_trc_gt_2way_seed",
                "source_updated_at_utc": FIXED_NOW.isoformat(),
                "is_primary": True,
            }
        )
        portal_id = next(iter(h.portal_store.records.keys()))

        # Consumer updates phone in Consumer Portal (and tries to change SAP-owned tariff_category)
        h.clock_now[0] = FIXED_NOW + timedelta(minutes=2)
        await h.push_inbound_and_deliver(
            {
                "connection_id": PORTAL_CONN_ID,
                "app_slug": "consumer_portal",
                "external_entity": "Consumer",
                "external_id": portal_id,
                "operation": GemOperation.UPDATE.value,
                "account_number": "CA-900200",
                "payload": {
                    "full_name": "Ramesh Kulkarni",
                    "tariff_category": "HT-IND",
                    "phone": "+91-9888877777",
                },
                "trace_id": "ig_trc_gt_portal_edit",
                "source_updated_at_utc": h.clock_now[0].isoformat(),
                "is_primary": False,
            }
        )

        # GridTwin SAP IS-U received real HTTP PATCH with new phone & protected LT-DOM tariff
        assert h.sap_store.records["SAP-BP-9002"]["phone"] == "+91-9888877777"
        assert h.sap_store.records["SAP-BP-9002"]["tariff_category"] == "LT-DOM"
        sap_header_count_after_patch = len(h.sap_store.received_headers)
        assert sap_header_count_after_patch == 1

        # SAP echoes back the exact synced state -> MUST be suppressed with zero outbound calls
        h.clock_now[0] = FIXED_NOW + timedelta(minutes=3)
        echo_res = await h.inbound_processor.process_inbound(
            EntityCrudInboundCommand(
                connection_id=SAP_CONN_ID,
                app_slug="sap_isu",
                external_entity="Consumer",
                external_id="SAP-BP-9002",
                operation=GemOperation.UPDATE,
                account_number="CA-900200",
                payload=dict(h.sap_store.records["SAP-BP-9002"]),
                trace_id="ig_trc_gt_sap_echo",
                source_updated_at_utc=h.clock_now[0],
                is_primary=True,
            )
        )
        assert echo_res.is_ok
        assert echo_res.unwrap().suppressed_echo is True
        assert echo_res.unwrap().suppressed_reason is InboundSuppressionReason.ECHO_LOOP_SUPPRESSED
        assert len(h.topic_queue.pending_messages) == 0
    finally:
        await h.aclose()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_gridtwin_oms_503_outage_isolates_blast_radius_replays_cleanly() -> None:
    """HTTP 503 on GridTwin OMS isolates only OMS as FAILED; 1-click replay heals OMS alone."""
    h = await build_gridtwin_entity_sync_harness()
    try:
        # Inject real HTTP 503 outage into GridTwin OMS ONLY
        h.oms_store.fail_status_code = 503
        await h.push_inbound_and_deliver(
            {
                "connection_id": SAP_CONN_ID,
                "app_slug": "sap_isu",
                "external_entity": "Consumer",
                "external_id": "SAP-BP-9003",
                "operation": GemOperation.CREATE.value,
                "account_number": "CA-900300",
                "payload": {"full_name": "Deepak Joshi", "phone": "+91-9700011223"},
                "trace_id": "ig_trc_gt_chaos_503",
                "source_updated_at_utc": FIXED_NOW.isoformat(),
                "is_primary": True,
            }
        )

        # MDM & Portal succeeded while OMS was isolated as FAILED
        assert len(h.mdm_store.records) == 1
        assert len(h.portal_store.records) == 1
        assert len(h.oms_store.records) == 0
        mdm_calls_before_replay = len(h.mdm_store.received_headers)

        failed_rows = await h.gem.list_by_sync_status(
            sync_statuses=(GemSyncStatus.FAILED,), entity_type=EnergyEntity.CONSUMER.value
        )
        assert len(failed_rows) == 1
        assert failed_rows[0].connection_id == OMS_CONN_ID
        assert failed_rows[0].last_error_code == "UPSTREAM_HTTP_503"

        # OMS recovers -> surgical replay of ONLY the failed OMS intent
        h.oms_store.fail_status_code = None
        h.clock_now[0] = FIXED_NOW + timedelta(minutes=1)
        oms_intent = next(
            i for i in h.topic_queue.all_intents if i.target_connection_id == OMS_CONN_ID
        )
        replay_outcome = await h.outbound_processor.dispatch_intent(oms_intent)
        assert replay_outcome.status is GemSyncStatus.SYNCED
        assert len(h.oms_store.records) == 1
        assert len(h.mdm_store.received_headers) == mdm_calls_before_replay
    finally:
        await h.aclose()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_gridtwin_permanent_disconnection_cascades_delete_blocks_resurrection() -> None:
    """SAP DELETE sends real HTTP DELETE to MDM, OMS, Portal and blocks late UPDATE retry."""
    h = await build_gridtwin_entity_sync_harness()
    try:
        await h.push_inbound_and_deliver(
            {
                "connection_id": SAP_CONN_ID,
                "app_slug": "sap_isu",
                "external_entity": "Consumer",
                "external_id": "SAP-BP-9004",
                "operation": GemOperation.CREATE.value,
                "account_number": "CA-900400",
                "payload": {"full_name": "Sunita Rao", "phone": "+91-9600011223"},
                "trace_id": "ig_trc_gt_del_seed",
                "source_updated_at_utc": FIXED_NOW.isoformat(),
                "is_primary": True,
            }
        )
        mdm_id = next(iter(h.mdm_store.records.keys()))
        oms_id = next(iter(h.oms_store.records.keys()))
        portal_id = next(iter(h.portal_store.records.keys()))

        h.clock_now[0] = FIXED_NOW + timedelta(minutes=5)
        await h.push_inbound_and_deliver(
            {
                "connection_id": SAP_CONN_ID,
                "app_slug": "sap_isu",
                "external_entity": "Consumer",
                "external_id": "SAP-BP-9004",
                "operation": GemOperation.DELETE.value,
                "account_number": "CA-900400",
                "payload": {},
                "trace_id": "ig_trc_gt_del_exec",
                "source_updated_at_utc": h.clock_now[0].isoformat(),
                "is_primary": True,
            }
        )

        # All 3 downstream GridTwin apps received live HTTP DELETE
        assert mdm_id in h.mdm_store.deleted_ids
        assert oms_id in h.oms_store.deleted_ids
        assert portal_id in h.portal_store.deleted_ids
        sap_gem = await h.gem.resolve_by_external(
            connection_id=SAP_CONN_ID, external_entity="Consumer", external_id="SAP-BP-9004"
        )
        assert sap_gem is not None
        assert sap_gem.lifecycle_state is GemLifecycleState.DELETED

        # Late out-of-order retry MUST NOT resurrect the deleted consumer
        h.clock_now[0] = FIXED_NOW + timedelta(minutes=10)
        late = await h.inbound_processor.process_inbound(
            EntityCrudInboundCommand(
                connection_id=SAP_CONN_ID,
                app_slug="sap_isu",
                external_entity="Consumer",
                external_id="SAP-BP-9004",
                operation=GemOperation.UPDATE,
                account_number="CA-900400",
                payload={"full_name": "Sunita Rao Stale"},
                trace_id="ig_trc_gt_late_retry",
                source_updated_at_utc=h.clock_now[0],
                is_primary=True,
            )
        )
        assert late.is_ok
        assert late.unwrap().suppressed_reason is InboundSuppressionReason.TOMBSTONE_REJECTED
    finally:
        await h.aclose()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_gridtwin_initial_push_seeds_portal_idempotently() -> None:
    """Day-0 Initial Full Push seeds 5 Hub Consumers into GridTwin Portal with zero duplicates."""
    h = await build_gridtwin_entity_sync_harness()
    try:
        portal_route = next(
            r for r in await h.routes.list_routes() if r.target_connection_id == PORTAL_CONN_ID
        )
        for idx in range(1, 6):
            c = Consumer.create(
                account_number=f"CA-DAY0-{idx:03d}",
                full_name=f"Utility Consumer {idx}",
                phone=f"+91-980000000{idx}",
                group_id=f"ig_grp_day0_{idx:03d}",
                source_connection_id=SAP_CONN_ID,
                external_entity_id=f"SAP-DAY0-{idx:03d}",
                is_primary=True,
                updated_at_utc=FIXED_NOW,
            ).unwrap()
            await h.consumers.upsert(c)

        req = InitialPushWorkflowInput(
            route_id=portal_route.id,
            target_connection_id=PORTAL_CONN_ID,
            target_app_slug="consumer_portal",
            target_external_entity="User",
            origin_trace_id="ig_trc_gt_day0_push",
            batch_size=10,
        )
        first = await h.initial_push_activities.push_consumer_page(req)
        assert first.dispatched_count == 5
        assert first.failed_count == 0
        assert len(h.portal_store.records) == 5

        # Re-running Initial Push skips all 5 synced records (zero duplicate HTTP POSTs)
        second = await h.initial_push_activities.push_consumer_page(req)
        assert second.dispatched_count == 0
        assert len(h.portal_store.records) == 5
        assert len(h.portal_store.received_headers) == 5
    finally:
        await h.aclose()
