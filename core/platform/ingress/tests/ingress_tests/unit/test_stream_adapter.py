"""Unit tests for core/platform/ingress InboundStreamBatchAdapter (zero mocks)."""

from __future__ import annotations

from collections.abc import Sequence
from typing import cast

import pytest

from audit import RawEventAuditRepositoryPort, RawEventStatus
from delivery_ledger import DeliveryLedgerRepositoryPort
from ingress import (
    InboundBindingConfig,
    InboundDisposition,
    InboundMessage,
    InboundOutcome,
    InboundPipelineRunner,
    InboundStreamBatchAdapter,
)
from pubsub import ConsumerVerdict, ReceivedMessage

from ._fakes import (
    T0_UTC,
    InMemoryAuditTap,
    InMemoryDeliveryRepo,
    InMemoryRawEventRepo,
)


def _msg(ack: str, payload: bytes, *, offset: int) -> ReceivedMessage:
    return ReceivedMessage(
        topic="demo.responses",
        ack_token=ack,
        key=f"k-{offset}",
        payload_bytes=payload,
        headers={},
        timestamp_utc=T0_UTC,
        message_id=f"m-{offset}",
        partition=0,
        offset=offset,
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_stream_adapter_routes_ack_reject_nack_with_audit_capture() -> None:
    raw_repo = InMemoryRawEventRepo()
    tap = InMemoryAuditTap()

    async def _handler(msgs: Sequence[InboundMessage]) -> tuple[InboundOutcome, ...]:
        out: list[InboundOutcome] = []
        for m in msgs:
            if m.payload.get("retry"):
                out.append(InboundOutcome(disposition=InboundDisposition.RETRYABLE_ERROR))
            else:
                out.append(InboundOutcome(disposition=InboundDisposition.PROCESSED))
        return tuple(out)

    binding = InboundBindingConfig(
        handler_key="demo.stream",
        module_name="demo",
        event_type="demo.stream",
        process_batch=_handler,
    )
    adapter = InboundStreamBatchAdapter(
        binding=binding,
        pipeline=InboundPipelineRunner(
            raw_event_repo=cast(RawEventAuditRepositoryPort, raw_repo),
            delivery_ledger_repo=cast(DeliveryLedgerRepositoryPort, InMemoryDeliveryRepo()),
            workflow_link_repo=None,
            stream_audit_tap=tap,
            clock=lambda: T0_UTC,
        ),
        clock=lambda: T0_UTC,
    )

    m_ok = _msg("0:0", b'{"vendor":"acme","val":1}', offset=0)
    m_bad = _msg("0:1", b"{not-json", offset=1)
    m_retry = _msg("0:2", b'{"vendor":"acme","retry":true}', offset=2)

    disp = await adapter.handle_batch((m_ok, m_bad, m_retry))
    assert disp.verdict_for(m_ok) is ConsumerVerdict.ACK
    assert disp.verdict_for(m_bad) is ConsumerVerdict.REJECT
    assert disp.verdict_for(m_retry) is ConsumerVerdict.NACK
    assert len(raw_repo.saved) == 3
    assert raw_repo.saved[1].status is RawEventStatus.QUARANTINED
    assert raw_repo.saved[1].quarantine_reason_code == "INVALID_INBOUND_JSON"
    assert len(tap.frames) == 3
    assert tap.frames[1].inbound_bytes == b"{not-json"

    # When every message in a batch is RETRYABLE_ERROR, adapter returns nack_all() cleanly
    all_retry = await adapter.handle_batch((m_retry,))
    assert all_retry.default_verdict is ConsumerVerdict.NACK
    assert all_retry.overrides == ()
