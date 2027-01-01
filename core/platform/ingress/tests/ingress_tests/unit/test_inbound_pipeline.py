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
    InboundBindingConfig,
    InboundDisposition,
    InboundMessage,
    InboundOutcome,
    InboundPipelineRunner,
    InboundTransport,
    OutboundEmission,
)
from temporal.index.ports import WorkflowIndexWritePort

from ._fakes import (
    T0_UTC,
    InMemoryAuditTap,
    InMemoryDeliveryRepo,
    InMemoryRawEventRepo,
    InMemoryWorkflowIndexRepo,
    InMemoryWorkflowLinkRepo,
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
        link_kind=WorkflowLinkKind.ASYNC_CALLBACK,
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
