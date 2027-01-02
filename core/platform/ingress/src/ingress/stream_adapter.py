"""Thin adapter bridging pubsub ReceivedMessage batches into InboundPipelineRunner."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Sequence
from dataclasses import replace
from datetime import datetime

import structlog

from ingress.contracts import (
    INGRESS_STREAM_DIRECT_TASK_QUEUE,
    InboundBindingConfig,
    InboundDisposition,
    InboundMessage,
    InboundOutcome,
    InboundTransport,
)
from ingress.pipeline import InboundPipelineRunner
from pubsub import BatchDisposition, ConsumerVerdict, ReceivedMessage
from seedwork import (
    TRACE_ID_PREFIX,
    JsonDict,
    generate_id,
    reject_non_standard_json_constant,
    utc_now,
)

logger = structlog.get_logger(__name__)

_TRACE_ID_HEADERS: tuple[str, ...] = (
    "x-integrena-trace-id",
    "x-trace-id",
    "trace_id",
    "trace-id",
)
_REPLAY_ID_HEADERS: tuple[str, ...] = ("x-integrena-replay-id", "replay_id")
_CORRELATION_ID_HEADERS: tuple[str, ...] = ("x-correlation-id", "correlation-id", "correlation_id")
_VENDOR_HEADERS: tuple[str, ...] = ("x-source-system", "x-vendor")


def _normalize_headers(msg: ReceivedMessage) -> dict[str, str] | None:
    if not msg.headers:
        return None
    lowered = {k.strip().lower(): v.strip() for k, v in msg.headers.items() if v and v.strip()}
    return lowered or None


def _lookup_header(lowered: dict[str, str] | None, names: tuple[str, ...]) -> str | None:
    if lowered is None:
        return None
    for name in names:
        val = lowered.get(name)
        if val:
            return val
    return None


def decode_pubsub_inbound_message(
    msg: ReceivedMessage,
    *,
    binding: InboundBindingConfig,
    now_utc: datetime,
) -> InboundMessage | None:
    """Decode one broker ReceivedMessage into a transport-agnostic InboundMessage."""
    try:
        decoded = json.loads(
            msg.payload_bytes.decode("utf-8"),
            parse_constant=reject_non_standard_json_constant,
        )
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError, ValueError):
        return None
    if not isinstance(decoded, dict):
        return None

    payload: JsonDict = decoded
    lowered_headers = _normalize_headers(msg)
    raw_trace = payload.get("trace_id")
    trace_id = (
        _lookup_header(lowered_headers, _TRACE_ID_HEADERS)
        or (raw_trace.strip() if isinstance(raw_trace, str) and raw_trace.strip() else None)
        or generate_id(TRACE_ID_PREFIX)
    )
    replay_id = _lookup_header(lowered_headers, _REPLAY_ID_HEADERS)
    raw_corr_camel = payload.get("correlationId")
    raw_corr_snake = payload.get("correlation_id")
    ext_corr = (
        _lookup_header(lowered_headers, _CORRELATION_ID_HEADERS)
        or (
            raw_corr_camel.strip()
            if isinstance(raw_corr_camel, str) and raw_corr_camel.strip()
            else None
        )
        or (
            raw_corr_snake.strip()
            if isinstance(raw_corr_snake, str) and raw_corr_snake.strip()
            else None
        )
    )
    raw_vendor = payload.get("vendor") or payload.get("source_system")
    source_system = (
        raw_vendor.strip().lower()
        if isinstance(raw_vendor, str) and raw_vendor.strip()
        else (
            _lookup_header(lowered_headers, _VENDOR_HEADERS)
            or msg.topic.strip().lower()
            or "stream"
        )
    )
    source_stream_ref = (
        f"kafka://{msg.topic}/{msg.partition}@{msg.offset}"
        if msg.partition is not None and msg.offset is not None
        else f"kafka://{msg.topic}/{msg.message_id}"
    )

    candidate = InboundMessage(
        trace_id=trace_id,
        transport=InboundTransport.KAFKA,
        source_system=source_system,
        payload=payload,
        payload_sha256=hashlib.sha256(msg.payload_bytes).hexdigest(),
        payload_bytes=len(msg.payload_bytes),
        received_at_utc=now_utc,
        handler_key=binding.handler_key,
        event_type=binding.event_type,
        external_correlation_id=ext_corr,
        source_stream_ref=source_stream_ref,
        replay_id=replay_id,
    )
    if binding.extract_vendor is not None:
        extracted = binding.extract_vendor(candidate)
        if extracted and extracted.strip():
            return replace(candidate, source_system=extracted.strip().lower())
    return candidate


def _build_quarantine_message(
    msg: ReceivedMessage,
    *,
    binding: InboundBindingConfig,
    now_utc: datetime,
) -> InboundMessage:
    lowered_headers = _normalize_headers(msg)
    trace_id = _lookup_header(lowered_headers, _TRACE_ID_HEADERS) or generate_id(TRACE_ID_PREFIX)
    source_system = (
        _lookup_header(lowered_headers, _VENDOR_HEADERS) or msg.topic.strip().lower() or "stream"
    )
    source_stream_ref = (
        f"kafka://{msg.topic}/{msg.partition}@{msg.offset}"
        if msg.partition is not None and msg.offset is not None
        else f"kafka://{msg.topic}/{msg.message_id}"
    )
    return InboundMessage(
        trace_id=trace_id,
        transport=InboundTransport.KAFKA,
        source_system=source_system,
        payload={},
        payload_sha256=hashlib.sha256(msg.payload_bytes).hexdigest(),
        payload_bytes=len(msg.payload_bytes),
        received_at_utc=now_utc,
        handler_key=binding.handler_key,
        event_type=binding.event_type,
        source_stream_ref=source_stream_ref,
    )


class InboundStreamBatchAdapter:
    """DIRECT_INGEST BatchMessageHandler delegating to InboundPipelineRunner (zero Temporal)."""

    def __init__(
        self,
        *,
        binding: InboundBindingConfig,
        pipeline: InboundPipelineRunner,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._binding = binding
        self._pipeline = pipeline
        self._clock = clock

    async def handle_batch(self, messages: Sequence[ReceivedMessage]) -> BatchDisposition:
        if not messages:
            return BatchDisposition.ack_all()

        now_utc = self._clock()
        batch_msgs: list[InboundMessage] = []
        batch_tokens: list[str] = []
        raw_bytes_map: dict[int, bytes] = {}
        pre_outcomes: dict[int, InboundOutcome] = {}
        overrides: dict[str, ConsumerVerdict] = {}

        for raw_msg in messages:
            idx = len(batch_msgs)
            parsed = decode_pubsub_inbound_message(raw_msg, binding=self._binding, now_utc=now_utc)
            raw_bytes_map[idx] = raw_msg.payload_bytes
            batch_tokens.append(raw_msg.ack_token)
            if parsed is None:
                batch_msgs.append(
                    _build_quarantine_message(raw_msg, binding=self._binding, now_utc=now_utc)
                )
                pre_outcomes[idx] = InboundOutcome(
                    disposition=InboundDisposition.QUARANTINED,
                    quarantine_code="INVALID_INBOUND_JSON",
                    remediation_hint=(
                        "Inbound Kafka payload is not a valid JSON object. "
                        "Inspect raw bytes and replay after correcting upstream serializer."
                    ),
                )
                overrides[raw_msg.ack_token] = ConsumerVerdict.REJECT
                continue
            batch_msgs.append(parsed)

        if batch_msgs:
            run_res = await self._pipeline.run_batch(
                binding=self._binding,
                messages=batch_msgs,
                record_raw_audits=self._binding.record_raw_event_audit_on_stream,
                index_task_queue=INGRESS_STREAM_DIRECT_TASK_QUEUE,
                raw_bytes_override=raw_bytes_map,
                pre_outcomes=pre_outcomes,
            )
            if run_res.is_err:
                logger.error(
                    "platform_ingress_stream_batch_failed",
                    handler_key=self._binding.handler_key,
                    error_code=run_res.unwrap_err().code,
                )
                return BatchDisposition.nack_all()
            for token, outcome in zip(batch_tokens, run_res.unwrap().outcomes, strict=True):
                if outcome.disposition is InboundDisposition.RETRYABLE_ERROR:
                    overrides[token] = ConsumerVerdict.NACK
                elif (
                    self._binding.reject_quarantined_on_stream
                    and outcome.disposition is InboundDisposition.QUARANTINED
                ):
                    overrides[token] = ConsumerVerdict.REJECT

        if not overrides:
            return BatchDisposition.ack_all()
        if len(overrides) == len(batch_tokens) and all(
            v is ConsumerVerdict.NACK for v in overrides.values()
        ):
            return BatchDisposition.nack_all()
        return BatchDisposition(
            default_verdict=ConsumerVerdict.ACK,
            overrides=tuple(overrides.items()),
        )


__all__ = ["InboundStreamBatchAdapter", "decode_pubsub_inbound_message"]
