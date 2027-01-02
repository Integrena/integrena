"""Narrow PG16 SAVEPOINT tests for all 5 Root-1 Observability engines and 24h index plans."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text

from audit import RawEventAudit, RawEventStatus, SqlAlchemyRawEventAuditRepository
from connections import (
    PipelineGraphSpec,
    PipelineStageMetricKind,
    PipelineStageMetricSpec,
    PipelineStageNode,
)
from correlation import (
    SqlAlchemyWorkflowLinkRepository,
    WorkflowLink,
    WorkflowLinkKind,
    WorkflowLinkStatus,
)
from database import DatabaseProvider
from delivery_ledger import (
    DeliveryLedgerEntry,
    DeliveryStatus,
    DeliveryTransport,
    SqlAlchemyDeliveryLedgerRepository,
)
from http_api.observability import (
    PlatformHealthOverviewService,
    PlatformLineageSearchService,
    PlatformPipelineMetricsService,
    PlatformRecordLineageService,
    PlatformWorkflowEnricher,
)
from runtime.entity_specs import (
    ColumnDataType,
    EntityColumnSpec,
    EntityStorageTier,
    EntityTableSpec,
    PiiVisibilityMode,
)
from seedwork import generate_id
from strace import (
    SqlAlchemyTraceRecordLinkRepository,
    TraceEvent,
    TraceRecordLink,
    trace_event_to_record,
)

from ._pg_savepoint import savepoint_db_provider


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_pg16_platform_observability_all_five_services_pii_oracle_guard(
    db_provider: DatabaseProvider,
) -> None:
    """Verify all 5 Root-1 services execute cleanly on PG16 in platform-only mode (0 solutions)."""
    async with savepoint_db_provider(db_provider) as sp_provider:
        tag = generate_id("ig_obs")[-10:]
        now = datetime.now(UTC)
        trace_id = f"ig_trc_obs_{tag}"
        corr_id = f"corr-obs-{tag}"
        sha = hashlib.sha256(f"obs-{tag}".encode()).hexdigest()

        raw_ev = RawEventAudit.received(
            source_system="erp_core",
            event_type="order.created",
            payload_sha256=sha,
            payload_bytes=128,
            request_payload_json={"order_code": f"ORD-{tag}"},
            external_dedup_key=f"dedup-obs-{tag}",
            trace_id=trace_id,
            correlation_id=corr_id,
            received_at_utc=now - timedelta(minutes=2),
        ).unwrap()
        raw_quar = RawEventAudit.received(
            source_system="erp_core",
            event_type="order.created",
            payload_sha256=sha,
            payload_bytes=64,
            request_payload_json={"bad": True},
            external_dedup_key=f"dedup-obs-q-{tag}",
            trace_id=f"{trace_id}_q",
            correlation_id=f"{corr_id}-q",
            received_at_utc=now - timedelta(minutes=1),
        ).unwrap()
        raw_quar = raw_quar.mark_quarantined(
            reason_code="MISSING_KEY",
            remediation_hint="Include order_code.",
            processed_at_utc=now,
        ).unwrap()

        dlv_in = DeliveryLedgerEntry.in_flight(
            idempotency_key=f"idem-obs-{tag}",
            target_system="billing_erp",
            transport=DeliveryTransport.REST,
            entity_type="ORDER",
            entity_id=f"ord-{tag}",
            trace_id=trace_id,
            correlation_id=corr_id,
            payload_sha256=sha,
            request_payload_json={"order_code": f"ORD-{tag}"},
            record_count=1,
            created_at_utc=now - timedelta(minutes=1),
        ).unwrap()
        dlv_failed = dlv_in.mark_failed(
            error_code="HTTP_503",
            error_detail="Billing maintenance",
            http_status_code=503,
            failed_at_utc=now,
        ).unwrap()

        async with sp_provider.session() as session:
            raw_repo = SqlAlchemyRawEventAuditRepository(session)
            assert (await raw_repo.save(raw_ev)).is_ok
            assert (await raw_repo.save(raw_quar)).is_ok

            dlv_repo = SqlAlchemyDeliveryLedgerRepository(session)
            assert (await dlv_repo.claim_in_flight(dlv_in)).is_ok
            assert (await dlv_repo.update_final(dlv_failed)).is_ok

            session.add(
                trace_event_to_record(
                    TraceEvent(
                        id=f"ig_tev_obs_{tag}",
                        trace_id=trace_id,
                        correlation_id=corr_id,
                        event_type="INGRESS_ACCEPTED",
                        actor="SYSTEM",
                        metadata={"source": "erp_core"},
                        created_at=now,
                    )
                )
            )

            link_repo = SqlAlchemyTraceRecordLinkRepository(session)
            await link_repo.bulk_upsert(
                (
                    TraceRecordLink.create(
                        trace_id=trace_id,
                        entity_key="orders",
                        record_id=f"ord-{tag}",
                        display_key=f"ORD-{tag}",
                        created_at_utc=now,
                    ),
                )
            )
            await session.commit()

        # 1. PlatformHealthOverviewService
        health_svc = PlatformHealthOverviewService(db_provider=sp_provider)
        health_res = await health_svc.get_health_overview(instance_id="cell-test", env="local")
        assert health_res.is_ok
        health = health_res.unwrap()
        assert health["instance_id"] == "cell-test"
        inbound_24h = health["inbound_events_24h"]
        quarantined_24h = health["quarantined_events_24h"]
        failed_dlv_24h = health["deliveries_failed_24h"]
        assert isinstance(inbound_24h, int) and inbound_24h >= 2
        assert isinstance(quarantined_24h, int) and quarantined_24h >= 1
        assert isinstance(failed_dlv_24h, int) and failed_dlv_24h >= 1
        assert health["extra_kpis"] == []

        # 2. PlatformPipelineMetricsService
        pipe_spec = PipelineGraphSpec(
            pipeline_id="orders_sync",
            name="Orders Sync",
            stages=(
                PipelineStageNode(
                    stage_id="in",
                    label="Inbound Orders",
                    kind="INGEST",
                    metric_spec=PipelineStageMetricSpec(
                        kind=PipelineStageMetricKind.RAW_EVENT_AUDIT,
                        event_types=("order.created",),
                    ),
                ),
                PipelineStageNode(
                    stage_id="out",
                    label="Billing Delivery",
                    kind="DELIVER",
                    metric_spec=PipelineStageMetricSpec(
                        kind=PipelineStageMetricKind.DELIVERY_LEDGER,
                        entity_types=("ORDER",),
                    ),
                ),
            ),
        )
        metrics_svc = PlatformPipelineMetricsService(db_provider=sp_provider)
        metrics = await metrics_svc.compute_stage_metrics(
            (pipe_spec,), since_utc=now - timedelta(hours=24)
        )
        by_stage = {s.stage_id: s for s in metrics["orders_sync"]}
        assert by_stage["in"].processed_24h >= 2
        assert by_stage["in"].failed_24h >= 1
        assert by_stage["out"].failed_24h >= 1

        # 3. PlatformLineageSearchService (with PII search-oracle guard)
        raw_spec = EntityTableSpec(
            entity_key="raw_events_probe",
            label="Raw Probe",
            canonical_entity_type="RAW_PROBE",
            primary_key="id",
            table_name="raw_event_audit",
            storage_tier=EntityStorageTier.POSTGRES,
            pii_protected=True,
            search_columns=("id", "external_dedup_key"),
            columns=(
                EntityColumnSpec("id", "ID", ColumnDataType.STRING, primary=True),
                EntityColumnSpec("external_dedup_key", "Dedup", ColumnDataType.STRING, pii=True),
            ),
        )
        lineage_svc = PlatformLineageSearchService(
            db_provider=sp_provider, entity_specs=(raw_spec,)
        )
        masked_oracle = await lineage_svc.search_lineage(
            query=f"dedup-obs-{tag}", visibility_mode=PiiVisibilityMode.MASKED
        )
        assert masked_oracle.is_ok
        assert masked_oracle.unwrap()["matched_records"] == []
        assert masked_oracle.unwrap()["pii_masked"] is True

        unmasked_hit = await lineage_svc.search_lineage(
            query=f"dedup-obs-{tag}", visibility_mode=PiiVisibilityMode.UNMASKED
        )
        assert unmasked_hit.is_ok
        unmasked_payload = unmasked_hit.unwrap()
        unmasked_matches = unmasked_payload["matched_records"]
        assert isinstance(unmasked_matches, list) and len(unmasked_matches) == 1
        assert unmasked_payload["pii_masked"] is False

        trace_hit = await lineage_svc.search_lineage(
            query=trace_id, visibility_mode=PiiVisibilityMode.MASKED
        )
        assert trace_hit.is_ok
        th = trace_hit.unwrap()
        diag = th["diagnosis"]
        assert isinstance(diag, dict) and diag["severity"] == "ERROR"
        th_raw = th["raw_events"]
        th_dlv = th["deliveries"]
        th_trc = th["traces"]
        assert isinstance(th_raw, list) and len(th_raw) >= 1
        assert isinstance(th_dlv, list) and len(th_dlv) >= 1
        assert isinstance(th_trc, list) and len(th_trc) >= 1

        # 4. PlatformWorkflowEnricher (trace_record_links join)
        enricher = PlatformWorkflowEnricher(db_provider=sp_provider)
        wf_ctx = await enricher.resolve_workflow_context(
            workflow_id=f"stream-events-{corr_id}",
            workflow_type="orders.SyncWorkflow",
        )
        assert len(wf_ctx.batch_records) == 1
        assert wf_ctx.batch_records[0].record_id == f"ord-{tag}"
        assert len(wf_ctx.deliveries) >= 1

        # 5. PlatformRecordLineageService
        rec_lineage_svc = PlatformRecordLineageService(
            db_provider=sp_provider,
            specs=(raw_spec,),
        )
        rec_lineage = await rec_lineage_svc.resolve_record_lineage(
            entity_key="raw_events_probe",
            record_id=f"ord-{tag}",
            raw_row={"id": f"ord-{tag}", "trace_id": trace_id, "correlation_id": corr_id},
            pii_masked=True,
            non_pii_lineage_payload=False,
            pii_protected=True,
        )
        rec_dlvs = rec_lineage["deliveries"]
        assert isinstance(rec_dlvs, list) and len(rec_dlvs) >= 1
        assert rec_lineage["raw_event"] is not None


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_pg16_observability_24h_composite_indexes_exist_index_scanned(
    db_provider: DatabaseProvider,
) -> None:
    """Verify platform_0013 composite 24h indexes exist on PG16 and planner can index-scan them."""
    expected_indexes = {
        "ix_trace_events_event_type_created",
        "ix_raw_event_audit_status_received",
        "ix_delivery_ledger_status_created",
        "ix_wf_exec_idx_status_start",
    }
    async with savepoint_db_provider(db_provider) as sp_provider, sp_provider.session() as session:
        rows = (
            (
                await session.execute(
                    text("SELECT indexname FROM pg_indexes WHERE schemaname = 'public'")
                )
            )
            .scalars()
            .all()
        )
        present = set(rows)
        missing = expected_indexes - present
        assert not missing, f"Missing platform_0013 composite indexes: {sorted(missing)}"

        await session.execute(text("SET LOCAL enable_seqscan = off"))
        since = datetime.now(UTC) - timedelta(hours=24)
        for sql, params in (
            (
                "EXPLAIN (FORMAT TEXT) SELECT count(id) FROM raw_event_audit "
                "WHERE status = :st AND received_at_utc >= :since",
                {"st": RawEventStatus.QUARANTINED.value, "since": since},
            ),
            (
                "EXPLAIN (FORMAT TEXT) SELECT count(id) FROM delivery_ledger "
                "WHERE status = :st AND created_at_utc >= :since",
                {"st": DeliveryStatus.FAILED.value, "since": since},
            ),
            (
                "EXPLAIN (FORMAT TEXT) SELECT count(id) FROM trace_events "
                "WHERE event_type = :et AND created_at_utc >= :since",
                {"et": "INGRESS_ACCEPTED", "since": since},
            ),
        ):
            plan_lines = (await session.execute(text(sql), params)).scalars().all()
            plan_text = "\n".join(plan_lines)
            assert "Index" in plan_text, f"Expected Index Scan in plan, got:\n{plan_text}"


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_pg16_workflow_enricher_resolves_webhook_command_workflow_via_trace_event(
    db_provider: DatabaseProvider,
) -> None:
    """Verify cmd:<slug>:<hash> workflows resolve raw_event and trace_id via trace_events."""
    async with savepoint_db_provider(db_provider) as sp_provider:
        tag = generate_id("ig_cmd")[-10:]
        now = datetime.now(UTC)
        trace_id = f"ig_trc_cmd_{tag}"
        wf_id = f"cmd:erp-commands:{tag}"
        sha = hashlib.sha256(f"cmd-{tag}".encode()).hexdigest()

        raw_ev = RawEventAudit.received(
            source_system="erp-commands",
            event_type="order.cancel",
            payload_sha256=sha,
            payload_bytes=96,
            request_payload_json={"external_batch_id": f"BATCH-{tag}"},
            external_dedup_key=f"dedup-cmd-{tag}",
            trace_id=trace_id,
            correlation_id=None,
            received_at_utc=now,
        ).unwrap()

        async with sp_provider.session() as session:
            raw_repo = SqlAlchemyRawEventAuditRepository(session)
            assert (await raw_repo.save(raw_ev)).is_ok
            session.add(
                trace_event_to_record(
                    TraceEvent(
                        id=f"ig_tev_cmd_{tag}",
                        trace_id=trace_id,
                        correlation_id=wf_id,
                        event_type="STARTED",
                        actor="erp-commands",
                        metadata={"workflow_id": wf_id, "raw_event_id": raw_ev.id},
                        created_at=now,
                    )
                )
            )
            await session.commit()

        enricher = PlatformWorkflowEnricher(db_provider=sp_provider)
        ctx = await enricher.resolve_workflow_context(
            workflow_id=wf_id,
            workflow_type="orders.CancelOrderWorkflow",
        )
        assert ctx.trace_id == trace_id
        assert ctx.raw_event is not None
        assert ctx.raw_event.id == raw_ev.id
        assert len(ctx.traces) >= 1


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_pg16_workflow_enricher_isolates_linked_steps(
    db_provider: DatabaseProvider,
) -> None:
    """Step 1 must never bleed Step 2's raw_event or deliveries (and vice versa)."""
    async with savepoint_db_provider(db_provider) as sp_provider:
        tag = generate_id("ig_iso")[-10:]
        now = datetime.now(UTC)
        step1_wf = f"profile-read:ig_prb_{tag}"
        step2_wf = f"ig_trc_s2_{tag}"
        step1_trace = f"ig_trc_s1_{tag}"
        step2_trace = f"ig_trc_s2_{tag}"
        shared_req_id = f"REQ-SHARED-{tag}"
        sha1 = hashlib.sha256(f"s1-{tag}".encode()).hexdigest()
        sha2 = hashlib.sha256(f"s2-{tag}".encode()).hexdigest()

        raw_s1 = RawEventAudit.received(
            source_system="ORACLE_MDMS",
            event_type="cmd.profile_read.instantaneous_profile.hesdb",
            payload_sha256=sha1,
            payload_bytes=120,
            request_payload_json={"requestId": shared_req_id},
            response_payload_json={"result": True, "requestId": shared_req_id},
            http_status_code=202,
            trace_id=step1_trace,
            correlation_id=shared_req_id,
            received_at_utc=now - timedelta(seconds=10),
        ).unwrap()
        raw_s2 = RawEventAudit.received(
            source_system="zonos",
            event_type="energy.profile_read.response",
            payload_sha256=sha2,
            payload_bytes=240,
            request_payload_json={"hesJobId": f"job-{tag}", "readings": []},
            response_payload_json=None,
            trace_id=step2_trace,
            correlation_id=shared_req_id,
            received_at_utc=now - timedelta(seconds=2),
        ).unwrap()

        dlv_s1 = DeliveryLedgerEntry.delivered_direct(
            idempotency_key=f"idem-s1-{tag}",
            target_system="zonos",
            transport=DeliveryTransport.REST,
            entity_type="PROFILE_READ_COMMAND",
            entity_id=f"cmd-{tag}",
            trace_id=step1_trace,
            correlation_id=shared_req_id,
            payload_sha256=sha1,
            record_count=1,
            http_status_code=202,
            request_payload_json={"deviceId": "DEV-1"},
            response_payload_json={"accepted": True, "hesJobId": f"job-{tag}"},
            delivered_at_utc=now - timedelta(seconds=9),
        ).unwrap()
        dlv_s2 = DeliveryLedgerEntry.delivered_direct(
            idempotency_key=f"idem-s2-{tag}",
            target_system="oracle_mdms",
            transport=DeliveryTransport.KAFKA,
            entity_type="PROFILE_READ_COMMAND",
            entity_id=f"cmd-{tag}",
            trace_id=step2_trace,
            correlation_id=shared_req_id,
            payload_sha256=sha2,
            record_count=1,
            request_payload_json={"deviceId": "DEV-1", "values": [1.5]},
            response_payload_json={
                "transport": "KAFKA",
                "topic": "INSTANTANEOUS_PROFILE",
                "message_id": f"INSTANTANEOUS_PROFILE:0:{tag}",
                "status": "BROKER_ACKNOWLEDGED",
            },
            external_ack_id=f"INSTANTANEOUS_PROFILE:0:{tag}",
            delivered_at_utc=now - timedelta(seconds=1),
        ).unwrap()

        link = WorkflowLink.create(
            module_name="energy",
            root_workflow_id=step1_wf,
            parent_workflow_id=step1_wf,
            parent_workflow_type="energy.InstantaneousHesdbProfileReadWorkflow",
            child_workflow_id=step2_wf,
            child_workflow_type="energy.InstantaneousHesdbProfileResponseWorkflow",
            link_kind=WorkflowLinkKind.ASYNC_RESPONSE,
            status=WorkflowLinkStatus.COMPLETED,
            correlation_key=f"zonos:job-{tag}",
            root_trace_id=step1_trace,
            child_trace_id=step2_trace,
            vendor="zonos",
            clock=lambda: now,
        )

        async with sp_provider.session() as session:
            raw_repo = SqlAlchemyRawEventAuditRepository(session)
            assert (await raw_repo.save(raw_s1)).is_ok
            assert (await raw_repo.save(raw_s2)).is_ok
            dlv_repo = SqlAlchemyDeliveryLedgerRepository(session)
            assert (await dlv_repo.record_delivered_batch((dlv_s1, dlv_s2))).is_ok
            wf_link_repo = SqlAlchemyWorkflowLinkRepository(session)
            assert (await wf_link_repo.register_links((link,))).is_ok
            await session.commit()

        enricher = PlatformWorkflowEnricher(db_provider=sp_provider)

        ctx1 = await enricher.resolve_workflow_context(
            workflow_id=step1_wf,
            workflow_type="energy.InstantaneousHesdbProfileReadWorkflow",
        )
        assert ctx1.trace_id == step1_trace
        assert ctx1.raw_event is not None and ctx1.raw_event.id == raw_s1.id
        assert ctx1.raw_event.response_payload_json == {"result": True, "requestId": shared_req_id}
        assert len(ctx1.deliveries) == 1
        assert ctx1.deliveries[0].target_system == "zonos"
        assert ctx1.deliveries[0].response_payload_json == {
            "accepted": True,
            "hesJobId": f"job-{tag}",
        }

        ctx2 = await enricher.resolve_workflow_context(
            workflow_id=step2_wf,
            workflow_type="energy.InstantaneousHesdbProfileResponseWorkflow",
        )
        assert ctx2.trace_id == step2_trace
        assert ctx2.raw_event is not None and ctx2.raw_event.id == raw_s2.id
        assert len(ctx2.deliveries) == 1
        assert ctx2.deliveries[0].target_system == "oracle_mdms"
        assert ctx2.deliveries[0].response_payload_json is not None
        assert ctx2.deliveries[0].response_payload_json["status"] == "BROKER_ACKNOWLEDGED"
