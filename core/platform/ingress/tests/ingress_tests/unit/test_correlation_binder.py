"""Unit tests for core/platform/ingress bulk WorkflowLink correlation binding (zero mocks)."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import timedelta
from typing import cast

import pytest

from correlation import (
    WorkflowLink,
    WorkflowLinkKind,
    WorkflowLinkRepositoryPort,
    WorkflowLinkStatus,
)
from ingress import (
    InboundBindingConfig,
    InboundDisposition,
    InboundMessage,
    InboundOutcome,
    InboundTransport,
    bind_inbound_correlations,
)
from seedwork import JsonDict

from ._fakes import T0_UTC, InMemoryWorkflowLinkRepo


async def _noop_handler(msgs: Sequence[InboundMessage]) -> tuple[InboundOutcome, ...]:
    return tuple(InboundOutcome(disposition=InboundDisposition.PROCESSED) for _ in msgs)


def _make_msg(
    trace_id: str,
    job_id: str | None,
    *,
    vendor: str = "acme",
    connection_id: str | None = "ig_con_1",
    replay_id: str | None = None,
) -> InboundMessage:
    payload: JsonDict = {"jobId": job_id} if job_id is not None else {}
    return InboundMessage(
        trace_id=trace_id,
        transport=InboundTransport.KAFKA,
        source_system=vendor,
        payload=payload,
        payload_sha256="a" * 64,
        payload_bytes=32,
        received_at_utc=T0_UTC,
        handler_key="demo.handler",
        event_type="demo.event",
        connection_id=connection_id,
        replay_id=replay_id,
    )


def _make_link(
    key: str,
    *,
    status: WorkflowLinkStatus = WorkflowLinkStatus.WAITING,
    expires_at_offset_s: int = 300,
) -> WorkflowLink:
    return WorkflowLink.create(
        module_name="demo",
        root_workflow_id="root:1",
        parent_workflow_id="root:1",
        parent_workflow_type="demo.DispatchWorkflow",
        child_workflow_type="demo.ResponseWorkflow",
        link_kind=WorkflowLinkKind.ASYNC_RESPONSE,
        status=status,
        correlation_key=key,
        connection_id="ig_con_1",
        vendor="acme",
        expires_at_utc=T0_UTC + timedelta(seconds=expires_at_offset_s),
        clock=lambda: T0_UTC - timedelta(minutes=1),
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_bind_inbound_correlations_classifies_outcomes_with_replay() -> None:
    waiting = _make_link("acme:J-OK", status=WorkflowLinkStatus.WAITING, expires_at_offset_s=300)
    done = _make_link("acme:J-DUP", status=WorkflowLinkStatus.COMPLETED, expires_at_offset_s=300)
    expired = _make_link("acme:J-LATE", status=WorkflowLinkStatus.WAITING, expires_at_offset_s=-5)
    link_repo = InMemoryWorkflowLinkRepo((waiting, done, expired))

    binding = InboundBindingConfig(
        handler_key="demo.handler",
        module_name="demo",
        event_type="demo.event",
        process_batch=_noop_handler,
        extract_correlation_key=lambda m: (
            f"{m.source_system}:{m.payload['jobId']}" if "jobId" in m.payload else None
        ),
        require_correlation_match=True,
        orphan_quarantine_code="ORPHAN_TEST",
    )

    msgs = (
        _make_msg("t_ok", "J-OK"),
        _make_msg("t_dup", "J-DUP"),
        _make_msg("t_late", "J-LATE"),
        _make_msg("t_orphan", "J-MISSING"),
        _make_msg("t_replay", "J-DUP", replay_id="rpl_1"),
        _make_msg("t_skip", "J-OK"),
    )
    res = await bind_inbound_correlations(
        binding=binding,
        messages=msgs,
        workflow_link_repo=cast(WorkflowLinkRepositoryPort, link_repo),
        now_utc=T0_UTC,
        skip_indices=frozenset({5}),
    )
    assert res.is_ok
    bound = res.unwrap()
    assert bound.ready_indices == (0, 4)
    assert bound.ready_messages[0].matched_link is not None
    assert bound.ready_messages[0].is_replay_append is False
    assert bound.ready_messages[1].is_replay_append is True
    assert bound.pre_outcomes[1].disposition is InboundDisposition.DUPLICATE
    assert bound.pre_outcomes[2].disposition is InboundDisposition.LATE
    assert bound.pre_outcomes[3].disposition is InboundDisposition.QUARANTINED
    assert bound.pre_outcomes[3].quarantine_code == "ORPHAN_TEST"
    assert len(bound.late_records) == 1
    assert 5 not in bound.pre_outcomes


@pytest.mark.unit
@pytest.mark.asyncio
async def test_bind_inbound_correlations_uses_extract_vendor_for_unbound_streams() -> None:
    waiting = _make_link(
        "acme:J-STREAM", status=WorkflowLinkStatus.WAITING, expires_at_offset_s=300
    )
    link_repo = InMemoryWorkflowLinkRepo((waiting,))

    binding = InboundBindingConfig(
        handler_key="demo.stream",
        module_name="demo",
        event_type="demo.event",
        process_batch=_noop_handler,
        extract_correlation_key=lambda m: (
            f"{m.payload['partner_vendor']}:{m.payload['jobId']}"
            if "partner_vendor" in m.payload and "jobId" in m.payload
            else None
        ),
        extract_vendor=lambda m: str(m.payload.get("partner_vendor") or "") or None,
        require_correlation_match=True,
    )

    unbound_kafka_msg = InboundMessage(
        trace_id="t_stream_ok",
        transport=InboundTransport.KAFKA,
        source_system="demo.shared.responses.topic",
        payload={"partner_vendor": "acme", "jobId": "J-STREAM"},
        payload_sha256="b" * 64,
        payload_bytes=48,
        received_at_utc=T0_UTC,
        handler_key="demo.stream",
        event_type="demo.event",
        connection_id=None,
    )
    res = await bind_inbound_correlations(
        binding=binding,
        messages=(unbound_kafka_msg,),
        workflow_link_repo=cast(WorkflowLinkRepositoryPort, link_repo),
        now_utc=T0_UTC,
    )
    assert res.is_ok
    bound = res.unwrap()
    assert bound.ready_indices == (0,)
    assert bound.ready_messages[0].matched_link is not None
    assert bound.ready_messages[0].matched_link.id == waiting.id


@pytest.mark.unit
@pytest.mark.asyncio
async def test_bind_inbound_correlations_blocks_vendor_spoofing_when_connection_bound() -> None:
    waiting = _make_link("acme:J-IDOR", status=WorkflowLinkStatus.WAITING, expires_at_offset_s=300)
    link_repo = InMemoryWorkflowLinkRepo((waiting,))

    binding = InboundBindingConfig(
        handler_key="demo.webhook",
        module_name="demo",
        event_type="demo.event",
        process_batch=_noop_handler,
        extract_correlation_key=lambda m: f"acme:{m.payload['jobId']}",
        extract_vendor=lambda m: str(m.payload.get("partner_vendor") or "") or None,
        require_correlation_match=True,
    )

    spoofed_msg = InboundMessage(
        trace_id="t_idor",
        transport=InboundTransport.WEBHOOK,
        source_system="other_vendor",
        payload={"partner_vendor": "acme", "jobId": "J-IDOR"},
        payload_sha256="c" * 64,
        payload_bytes=48,
        received_at_utc=T0_UTC,
        handler_key="demo.webhook",
        event_type="demo.event",
        connection_id="ig_con_other",
    )
    res = await bind_inbound_correlations(
        binding=binding,
        messages=(spoofed_msg,),
        workflow_link_repo=cast(WorkflowLinkRepositoryPort, link_repo),
        now_utc=T0_UTC,
    )
    assert res.is_ok
    bound = res.unwrap()
    assert bound.ready_indices == ()
    assert bound.pre_outcomes[0].disposition is InboundDisposition.QUARANTINED
