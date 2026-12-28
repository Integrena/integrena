"""Unit tests for DIRECT_INGEST stream dispatch, multi-tenant isolation (K-08), and multi-solution registry."""

from __future__ import annotations

import contextlib
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime
from typing import cast

import pytest

from connections import (
    EntityRecordIngestorRegistry,
    IngestedRecordRef,
)
from pubsub import (
    DATA_WEBHOOK_INGRESS_TOPIC,
    BatchDisposition,
    BatchMessageHandler,
    ConsumerVerdict,
    ReceivedMessage,
)
from runtime import CallableRef, ModuleManifest, StreamTriggerSpec
from runtime.worker import RuntimeContext, compose_entity_ingestors
from seedwork import DomainError, JsonDict, Result
from temporal import StreamDispatchMode, WorkflowCatalog
from worker._stream_direct_dispatch import resolve_direct_stream_handler
from worker.catalog import build_cell_stream_triggers
from worker.stream_tenancy import TENANT_HEADER_NAME
from worker.webhook_stream import PLATFORM_WEBHOOK_DATA_TRIGGER_NAME

_ACTIVE_TENANT: list[str | None] = [None]
_CAPTURED_CALLS: list[tuple[str | None, tuple[str, ...]]] = []


def _sample_direct_factory(_ctx: RuntimeContext) -> BatchMessageHandler:
    async def _handle(messages: Sequence[ReceivedMessage]) -> BatchDisposition:
        _CAPTURED_CALLS.append((_ACTIVE_TENANT[0], tuple(m.ack_token for m in messages)))
        return BatchDisposition.ack_all()

    return _handle


class _AlphaIngestor:
    @property
    def entity_type(self) -> str:
        return "ALPHA_ENTITY"

    async def ingest_record(
        self,
        *,
        record: JsonDict,
        correlation_id: str,
        now_utc: datetime,
        source_connection_id: str | None = None,
        source_event_id: str | None = None,
    ) -> Result[IngestedRecordRef, DomainError]:
        _ = (record, correlation_id, now_utc, source_connection_id, source_event_id)
        return Result.ok(IngestedRecordRef("alpha", "a1", "A-1"))


class _BetaIngestor:
    @property
    def entity_type(self) -> str:
        return "BETA_ENTITY"

    async def ingest_record(
        self,
        *,
        record: JsonDict,
        correlation_id: str,
        now_utc: datetime,
        source_connection_id: str | None = None,
        source_event_id: str | None = None,
    ) -> Result[IngestedRecordRef, DomainError]:
        _ = (record, correlation_id, now_utc, source_connection_id, source_event_id)
        return Result.ok(IngestedRecordRef("beta", "b1", "B-1"))


def _build_alpha_ingestors(_ctx: RuntimeContext) -> EntityRecordIngestorRegistry:
    return EntityRecordIngestorRegistry((_AlphaIngestor(),))


def _build_beta_ingestors(_ctx: RuntimeContext) -> EntityRecordIngestorRegistry:
    return EntityRecordIngestorRegistry((_BetaIngestor(),))


def _msg(ack_token: str, *, tenant_id: str | None = None) -> ReceivedMessage:
    headers = {TENANT_HEADER_NAME: tenant_id} if tenant_id is not None else {}
    return ReceivedMessage(
        topic=DATA_WEBHOOK_INGRESS_TOPIC,
        ack_token=ack_token,
        key=f"key-{ack_token}",
        payload_bytes=b"{}",
        headers=headers,
        timestamp_utc=datetime(2026, 6, 1, 12, 0, tzinfo=UTC),
        message_id=f"ev-{ack_token}",
        partition=0,
        offset=int(ack_token),
    )


@contextlib.contextmanager
def _bind_tenant(tenant_id: str) -> Iterator[None]:
    prev = _ACTIVE_TENANT[0]
    _ACTIVE_TENANT[0] = tenant_id
    try:
        yield
    finally:
        _ACTIVE_TENANT[0] = prev


@pytest.mark.unit
@pytest.mark.asyncio
async def test_direct_ingest_stream_isolates_multi_tenant_batches_k08() -> None:
    _CAPTURED_CALLS.clear()
    spec = StreamTriggerSpec(
        trigger_name="test_direct",
        topic=DATA_WEBHOOK_INGRESS_TOPIC,
        consumer_group="cg-test",
        dispatch_mode=StreamDispatchMode.DIRECT_INGEST,
        direct_handler_factory=CallableRef(__name__, "_sample_direct_factory"),
    )
    handler = resolve_direct_stream_handler(
        spec,
        runtime_context=cast("RuntimeContext", object()),
        bound_tenant_scope=_bind_tenant,
    )
    batch = [
        _msg("1", tenant_id="tenant-a"),
        _msg("2", tenant_id=None),
        _msg("3", tenant_id="tenant-b"),
        _msg("4", tenant_id="bad tenant!"),
        _msg("5", tenant_id="tenant-a"),
    ]
    disp = await handler(batch)
    assert disp.verdict_for(batch[0]) is ConsumerVerdict.ACK
    assert disp.verdict_for(batch[1]) is ConsumerVerdict.REJECT
    assert disp.verdict_for(batch[2]) is ConsumerVerdict.ACK
    assert disp.verdict_for(batch[3]) is ConsumerVerdict.REJECT
    assert disp.verdict_for(batch[4]) is ConsumerVerdict.ACK
    assert _CAPTURED_CALLS == [
        ("tenant-a", ("1", "5")),
        ("tenant-b", ("3",)),
    ]


@pytest.mark.unit
def test_multi_solution_entity_ingestors_compose_without_topic_collision() -> None:
    mod_a = ModuleManifest(
        name="solution_alpha",
        entity_ingestors_factory=CallableRef(__name__, "_build_alpha_ingestors"),
    )
    mod_b = ModuleManifest(
        name="solution_beta",
        entity_ingestors_factory=CallableRef(__name__, "_build_beta_ingestors"),
    )
    merged = compose_entity_ingestors((mod_a, mod_b), cast("RuntimeContext", object()))
    assert merged.registered_entity_types() == ("ALPHA_ENTITY", "BETA_ENTITY")

    triggers_default = build_cell_stream_triggers(
        (mod_a, mod_b), WorkflowCatalog.from_workflows(())
    )
    assert PLATFORM_WEBHOOK_DATA_TRIGGER_NAME in triggers_default
    assert triggers_default[PLATFORM_WEBHOOK_DATA_TRIGGER_NAME].topic == DATA_WEBHOOK_INGRESS_TOPIC

    triggers_billing = build_cell_stream_triggers(
        (mod_a, mod_b), WorkflowCatalog.from_workflows(()), app_slug="billing"
    )
    assert (
        triggers_billing[PLATFORM_WEBHOOK_DATA_TRIGGER_NAME].topic
        == f"{DATA_WEBHOOK_INGRESS_TOPIC}.billing"
    )

    with pytest.raises(ValueError, match="Duplicate EntityRecordIngestorPort"):
        compose_entity_ingestors((mod_a, mod_a), cast("RuntimeContext", object()))
