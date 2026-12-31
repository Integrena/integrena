"""Tiered payload hydration (Inline JSONB -> Cold .igb Byte-Range -> Hot Kafka Seek) for API detail."""

from __future__ import annotations

import asyncio
from typing import cast

import structlog

from audit import RawEventAudit
from audit.stream_archive.ports import PayloadReadSource, TieredPayloadReaderPort
from delivery_ledger import DeliveryLedgerEntry
from http_api import (
    PiiVisibilityMode,
    RecordLineageDeliveryResponse,
    RecordRawEventLineageResponse,
    WorkflowPipelineContext,
    serialize_delivery_lineage,
    serialize_raw_event_lineage,
)
from seedwork import JsonDict, JsonValue


def _wrap_json_payload(parsed: JsonDict | list[object] | None, raw_bytes: bytes) -> JsonDict:
    if isinstance(parsed, dict):
        return parsed
    if isinstance(parsed, list):
        return {"items": cast(list[JsonValue], parsed)}
    return {"raw_text": raw_bytes.decode("utf-8", errors="replace")}


logger = structlog.get_logger(__name__)


async def serialize_and_hydrate_raw_event(
    raw_event: RawEventAudit,
    *,
    visibility_mode: PiiVisibilityMode,
    tiered_reader: TieredPayloadReaderPort | None,
) -> RecordRawEventLineageResponse:
    """Serialize RawEventAudit and hydrate off-DB tiered payload bytes when UNMASKED."""
    dto = serialize_raw_event_lineage(raw_event, visibility_mode=visibility_mode)
    if visibility_mode is not PiiVisibilityMode.UNMASKED:
        return dto
    if dto.request_payload_json is not None:
        return dto.model_copy(update={"payload_read_source": PayloadReadSource.INLINE_DB.value})
    if tiered_reader is None:
        return dto
    if raw_event.bronze_uri is None and raw_event.payload_hot_ref is None:
        return dto

    res = await tiered_reader.read_inbound_payload(
        inline_json=None,
        bronze_uri=raw_event.bronze_uri,
        bronze_byte_offset=raw_event.bronze_byte_offset,
        bronze_byte_length=raw_event.bronze_byte_length,
        bronze_codec=raw_event.bronze_codec,
        bronze_frame_sha256=raw_event.bronze_frame_sha256,
        payload_hot_ref=raw_event.payload_hot_ref,
    )
    if res.is_err:
        logger.error(
            "api_tiered_inbound_payload_read_failed",
            raw_event_id=raw_event.id,
            error_code=res.unwrap_err().code,
        )
        return dto
    resolved = res.unwrap()
    return dto.model_copy(
        update={
            "request_payload_json": _wrap_json_payload(
                resolved.payload_json, resolved.payload_bytes
            ),
            "payload_read_source": resolved.read_source.value,
        }
    )


async def serialize_and_hydrate_delivery(
    delivery: DeliveryLedgerEntry,
    *,
    visibility_mode: PiiVisibilityMode,
    tiered_reader: TieredPayloadReaderPort | None,
) -> RecordLineageDeliveryResponse:
    """Serialize DeliveryLedgerEntry and hydrate off-DB tiered outbound bytes when UNMASKED."""
    dto = serialize_delivery_lineage(delivery, visibility_mode=visibility_mode)
    if visibility_mode is not PiiVisibilityMode.UNMASKED:
        return dto
    if dto.request_payload_json is not None:
        return dto.model_copy(update={"payload_read_source": PayloadReadSource.INLINE_DB.value})
    if tiered_reader is None:
        return dto
    if delivery.outbound_payload_uri is None and delivery.payload_hot_ref is None:
        return dto

    res = await tiered_reader.read_outbound_payload(
        inline_json=None,
        outbound_payload_uri=delivery.outbound_payload_uri,
        outbound_byte_offset=delivery.outbound_byte_offset,
        outbound_byte_length=delivery.outbound_byte_length,
        outbound_codec=delivery.outbound_codec,
        outbound_frame_sha256=delivery.outbound_frame_sha256,
        payload_hot_ref=delivery.payload_hot_ref,
    )
    if res.is_err:
        logger.error(
            "api_tiered_outbound_payload_read_failed",
            delivery_id=delivery.id,
            error_code=res.unwrap_err().code,
        )
        return dto
    resolved = res.unwrap()
    return dto.model_copy(
        update={
            "request_payload_json": _wrap_json_payload(
                resolved.payload_json, resolved.payload_bytes
            ),
            "payload_read_source": resolved.read_source.value,
        }
    )


_MAX_CONCURRENT_HYDRATIONS = 8


async def hydrate_workflow_pipeline_payloads(
    pipeline_ctx: WorkflowPipelineContext | None,
    *,
    visibility_mode: PiiVisibilityMode,
    tiered_reader: TieredPayloadReaderPort | None,
) -> tuple[
    RecordRawEventLineageResponse | None,
    list[RecordRawEventLineageResponse],
    list[RecordLineageDeliveryResponse],
]:
    """Hydrate raw_event, quarantined_events, and deliveries concurrently with bounded concurrency."""
    if pipeline_ctx is None:
        return (None, [], [])
    sem = asyncio.Semaphore(_MAX_CONCURRENT_HYDRATIONS)

    async def _hydrate_raw(ev: RawEventAudit) -> RecordRawEventLineageResponse:
        async with sem:
            return await serialize_and_hydrate_raw_event(
                ev, visibility_mode=visibility_mode, tiered_reader=tiered_reader
            )

    async def _hydrate_dlv(dlv: DeliveryLedgerEntry) -> RecordLineageDeliveryResponse:
        async with sem:
            return await serialize_and_hydrate_delivery(
                dlv, visibility_mode=visibility_mode, tiered_reader=tiered_reader
            )

    raw_coro = _hydrate_raw(pipeline_ctx.raw_event) if pipeline_ctx.raw_event is not None else None
    quarantine_coros = [_hydrate_raw(q) for q in pipeline_ctx.quarantined_events]
    delivery_coros = [_hydrate_dlv(d) for d in pipeline_ctx.deliveries]

    raw_ev: RecordRawEventLineageResponse | None = None
    if raw_coro is not None:
        raw_ev, quarantined, deliveries = await asyncio.gather(
            raw_coro,
            asyncio.gather(*quarantine_coros),
            asyncio.gather(*delivery_coros),
        )
        return (raw_ev, list(quarantined), list(deliveries))
    quarantined, deliveries = await asyncio.gather(
        asyncio.gather(*quarantine_coros),
        asyncio.gather(*delivery_coros),
    )
    return (None, list(quarantined), list(deliveries))


__all__ = [
    "hydrate_workflow_pipeline_payloads",
    "serialize_and_hydrate_delivery",
    "serialize_and_hydrate_raw_event",
]
