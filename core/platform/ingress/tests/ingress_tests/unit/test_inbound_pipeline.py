"""Unit tests for core/platform/ingress InboundPipelineRunner end-to-end persistence (zero mocks)."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import timedelta
from typing import cast

import pytest

from audit import RawEventAuditRepositoryPort, RawEventStatus
from correlation import (
    WorkflowLink,
    WorkflowLinkKind,
    WorkflowLinkRepositoryPort,
    WorkflowLinkStatus,
)
from delivery_ledger import DeliveryLedgerRepositoryPort, DeliveryTransport
from ingress import (
    INGRESS_STREAM_DIRECT_TASK_QUEUE,
    ClaimCheckOutcomeStatus,
    InboundBindingConfig,
    InboundClaimCheckInput,
    InboundDisposition,
    InboundMessage,
    InboundOutcome,
    InboundPipelineRunner,
    InboundTransport,
    OutboundEmission,
    execute_single_claim_check_outcome,
)
from storage.ports import ObjectStoragePort
from temporal.index.ports import WorkflowIndexWritePort

from ._fakes import (
    T0_UTC,
    InMemoryAuditTap,
    InMemoryDeliveryRepo,
    InMemoryObjectStorage,
    InMemoryRawEventRepo,
    InMemoryWorkflowIndexRepo,
    InMemoryWorkflowLinkRepo,
    StubRawEvent,
)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_pipeline_runner_persists_bulk_observability_for_bound_message() -> None:
    link = WorkflowLink.create(
        module_name="demo",
        root_workflow_id="root:wf-1",
        parent_workflow_id="root:wf-1",
        parent_workflow_type="demo.DispatchWorkflow",
        child_workflow_type="demo.ResponseWorkflow",
        link_kind=WorkflowLinkKind.ASYNC_RESPONSE,
        status=WorkflowLinkStatus.WAITING,
        correlation_key="acme:JOB-1",
        vendor="acme",
        expires_at_utc=T0_UTC + timedelta(minutes=10),
        clock=lambda: T0_UTC - timedelta(minutes=1),
    )
    raw_repo = InMemoryRawEventRepo()
    dlv_repo = InMemoryDeliveryRepo()
    link_repo = InMemoryWorkflowLinkRepo((link,))
    idx_repo = InMemoryWorkflowIndexRepo()
    tap = InMemoryAuditTap()

    async def _process(msgs: Sequence[InboundMessage]) -> tuple[InboundOutcome, ...]:
        return tuple(
            InboundOutcome(
                disposition=InboundDisposition.PROCESSED,
                workflow_type_for_index="demo.ResponseWorkflow",
                emissions=(
                    OutboundEmission(
                        idempotency_key=f"out:{m.trace_id}",
                        target_system="downstream_app",
                        transport=DeliveryTransport.KAFKA,
                        entity_type="DEMO_RECORD",
                        entity_id="rec_1",
                        record_count=2,
                        payload_bytes=b'{"ok":true}',
                        audit_json={"ok": True},
                    ),
                ),
                terminal_link_status=WorkflowLinkStatus.COMPLETED,
                correlation_id_for_audit="EXT-CORR-1",
            )
            for m in msgs
        )

    binding = InboundBindingConfig(
        handler_key="demo.response",
        module_name="demo",
        event_type="demo.response",
        process_batch=_process,
        extract_correlation_key=lambda m: f"{m.source_system}:{m.payload.get('jobId')}",
    )
    runner = InboundPipelineRunner(
        raw_event_repo=cast(RawEventAuditRepositoryPort, raw_repo),
        delivery_ledger_repo=cast(DeliveryLedgerRepositoryPort, dlv_repo),
        workflow_link_repo=cast(WorkflowLinkRepositoryPort, link_repo),
        workflow_index_repo=cast(WorkflowIndexWritePort, idx_repo),
        stream_audit_tap=tap,
        clock=lambda: T0_UTC,
    )
    msg = InboundMessage(
        trace_id="ig_trc_pipe1",
        transport=InboundTransport.KAFKA,
        source_system="acme",
        payload={"jobId": "JOB-1"},
        payload_sha256="b" * 64,
        payload_bytes=17,
        received_at_utc=T0_UTC,
        handler_key="demo.response",
        event_type="demo.response",
        source_stream_ref="kafka://demo.in/0@1",
    )

    res = await runner.run_batch(
        binding=binding,
        messages=(msg,),
        record_raw_audits=True,
        index_task_queue=INGRESS_STREAM_DIRECT_TASK_QUEUE,
    )
    assert res.is_ok
    batch_out = res.unwrap()
    assert batch_out.outcomes[0].disposition is InboundDisposition.PROCESSED
    assert batch_out.messages[0].matched_link is not None
    assert len(raw_repo.saved) == 1
    assert raw_repo.saved[0].status is RawEventStatus.NORMALIZED
    assert raw_repo.saved[0].payload_hot_ref is not None
    assert raw_repo.saved[0].request_payload_json is None
    assert len(dlv_repo.recorded) == 1
    assert dlv_repo.recorded[0].payload_hot_ref == raw_repo.saved[0].payload_hot_ref
    assert link_repo.links[0].status is WorkflowLinkStatus.COMPLETED
    assert len(idx_repo.upserted) == 1
    assert idx_repo.upserted[0].workflow_type == "demo.ResponseWorkflow"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_execute_single_claim_check_outcome_maps_all_dispositions() -> None:
    link = WorkflowLink.create(
        module_name="demo",
        root_workflow_id="root:wf-1",
        parent_workflow_id="root:wf-1",
        parent_workflow_type="demo.DispatchWorkflow",
        child_workflow_type="demo.ResponseWorkflow",
        link_kind=WorkflowLinkKind.ASYNC_RESPONSE,
        status=WorkflowLinkStatus.WAITING,
        correlation_key="acme:JOB-1",
        vendor="acme",
        expires_at_utc=T0_UTC + timedelta(minutes=10),
        clock=lambda: T0_UTC - timedelta(minutes=1),
    )
    expired_link = WorkflowLink.create(
        module_name="demo",
        root_workflow_id="root:wf-exp",
        parent_workflow_id="root:wf-exp",
        parent_workflow_type="demo.DispatchWorkflow",
        child_workflow_type="demo.ResponseWorkflow",
        link_kind=WorkflowLinkKind.ASYNC_RESPONSE,
        status=WorkflowLinkStatus.EXPIRED,
        correlation_key="acme:JOB-EXP",
        vendor="acme",
        expires_at_utc=T0_UTC - timedelta(minutes=1),
        clock=lambda: T0_UTC - timedelta(minutes=5),
    )
    raw_repo = InMemoryRawEventRepo(
        {
            "raw-ok": StubRawEvent("raw-ok", "acme", None, {"jobId": "JOB-1"}),
            "raw-exp": StubRawEvent("raw-exp", "acme", None, {"jobId": "JOB-EXP"}),
            "raw-orphan": StubRawEvent("raw-orphan", "acme", None, {"jobId": "JOB-MISS"}),
            "raw-bad": StubRawEvent("raw-bad", "acme", "bronze/bad.json", None),
        }
    )
    storage = InMemoryObjectStorage({"bronze/bad.json": b"{invalid"})
    link_repo = InMemoryWorkflowLinkRepo((link, expired_link))

    async def _process(msgs: Sequence[InboundMessage]) -> tuple[InboundOutcome, ...]:
        return tuple(
            InboundOutcome(
                disposition=InboundDisposition.PROCESSED,
                emissions=(
                    OutboundEmission(
                        idempotency_key=f"out:{m.trace_id}",
                        target_system="downstream",
                        transport=DeliveryTransport.KAFKA,
                        entity_type="DEMO",
                        entity_id="rec-1",
                        record_count=3,
                        payload_bytes=b"{}",
                        audit_json={},
                    ),
                ),
                terminal_link_status=WorkflowLinkStatus.COMPLETED,
            )
            for m in msgs
        )

    binding = InboundBindingConfig(
        handler_key="demo.response",
        module_name="demo",
        event_type="demo.response",
        process_batch=_process,
        extract_correlation_key=lambda m: f"{m.source_system}:{m.payload.get('jobId')}",
        require_correlation_match=True,
        orphan_quarantine_code="DEMO_ORPHAN",
    )

    async def _run(raw_id: str, trace_id: str) -> tuple[str, str | None, int]:
        res = await execute_single_claim_check_outcome(
            claim=InboundClaimCheckInput(
                handler_key="demo.response",
                raw_event_id=raw_id,
                trace_id=trace_id,
                endpoint_slug="acme",
            ),
            binding=binding,
            raw_event_repo=cast(RawEventAuditRepositoryPort, raw_repo),
            object_storage=cast(ObjectStoragePort, storage),
            connection_repo=None,
            delivery_ledger_repo=cast(DeliveryLedgerRepositoryPort, InMemoryDeliveryRepo()),
            workflow_link_repo=cast(WorkflowLinkRepositoryPort, link_repo),
            clock=lambda: T0_UTC,
        )
        assert res.is_ok
        out = res.unwrap()
        return out.status, out.parent_workflow_id, out.records_published

    assert await _run("raw-ok", "trc-1") == (ClaimCheckOutcomeStatus.SUCCESS.value, "root:wf-1", 3)
    dup_status, _, dup_count = await _run("raw-ok", "trc-2")
    assert (dup_status, dup_count) == (ClaimCheckOutcomeStatus.DUPLICATE_IGNORED.value, 0)
    late_status, _, late_count = await _run("raw-exp", "trc-3")
    assert (late_status, late_count) == (ClaimCheckOutcomeStatus.LATE_SUPPRESSED.value, 0)
    assert await _run("raw-orphan", "trc-4") == (ClaimCheckOutcomeStatus.NOT_FOUND.value, None, 0)
    assert await _run("raw-bad", "trc-5") == (
        ClaimCheckOutcomeStatus.INVALID_PAYLOAD.value,
        None,
        0,
    )
