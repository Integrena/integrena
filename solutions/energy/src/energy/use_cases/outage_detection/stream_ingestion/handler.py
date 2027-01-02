"""Direct-ingest Kafka micro-batch handler for real-time HES -> OMS outage telemetry (zero Temporal)."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

import structlog

from audit import RawEventAudit, RawEventAuditRepositoryPort
from energy.domain.models import MeterAssetRepositoryPort, MeterEvent, MeterEventRepositoryPort
from energy.use_cases.outage_detection.contracts import OutageTelemetryBatchStats
from energy.use_cases.outage_detection.oms_gateway import OmsPublisherPort
from energy.use_cases.outage_detection.stream_ingestion.bronze_audit import (
    finalize_batch_audit,
    persist_initial_batch_audit,
)
from energy.use_cases.outage_detection.stream_ingestion.meter_event_upserter import (
    bulk_upsert_meter_events,
    deduplicate_events,
    enrich_and_build_meter_events,
    publish_open_outages_to_oms,
)
from energy.use_cases.outage_detection.stream_ingestion.payload_parser import decode_outage_messages
from energy.use_cases.outage_detection.stream_ingestion.trace_observability import (
    derive_batch_identity,
    disposition_for_rejected,
    persist_outage_stream_trace,
)
from pubsub import BatchDisposition, ReceivedMessage
from seedwork import DomainError, utc_now
from storage import ObjectStoragePort
from strace import TraceRecordLinkRepositoryPort, TraceRepositoryPort

logger = structlog.get_logger(__name__)

_DEFAULT_STREAM_SOURCE_SYSTEM = "hes_stream"
_MULTI_VENDOR_SOURCE_SYSTEM = "hes_multi_vendor"


@dataclass(frozen=True, slots=True)
class _BatchRunContext:
    batch_dedup_key: str
    trace_id: str
    external_correlation_id: str | None
    source_topic: str
    received_at_utc: datetime
    received_count: int
    rejected_count: int


def _nack_result(
    ctx: _BatchRunContext, *, upserted_count: int = 0, published_count: int = 0
) -> tuple[BatchDisposition, OutageTelemetryBatchStats]:
    return (
        BatchDisposition.nack_all(),
        OutageTelemetryBatchStats(
            received_count=ctx.received_count,
            upserted_count=upserted_count,
            published_count=published_count,
            rejected_count=ctx.rejected_count,
            nacked_count=ctx.received_count,
        ),
    )


class OutageTelemetryStreamHandler:
    """Stateless direct-ingest Kafka micro-batch handler for real-time outage ingestion and OMS fan-out."""

    def __init__(
        self,
        *,
        meter_asset_repo: MeterAssetRepositoryPort,
        meter_event_repo: MeterEventRepositoryPort,
        oms_publisher: OmsPublisherPort,
        raw_event_repo: RawEventAuditRepositoryPort | None = None,
        object_storage: ObjectStoragePort | None = None,
        trace_repo: TraceRepositoryPort | None = None,
        trace_record_link_repo: TraceRecordLinkRepositoryPort | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._meter_asset_repo = meter_asset_repo
        self._meter_event_repo = meter_event_repo
        self._oms_publisher = oms_publisher
        self._raw_event_repo = raw_event_repo
        self._object_storage = object_storage
        self._trace_repo = trace_repo
        self._trace_record_link_repo = trace_record_link_repo
        self._clock = clock

    async def handle_batch(self, messages: Sequence[ReceivedMessage]) -> BatchDisposition:
        """``BatchMessageHandler`` entrypoint invoked directly by ``cell-stream-worker``."""
        disposition, _ = await self.process_batch(messages)
        return disposition

    async def process_batch(
        self,
        messages: Sequence[ReceivedMessage],
        *,
        correlation_id: str | None = None,
        trace_id: str | None = None,
        source_topic: str | None = None,
    ) -> tuple[BatchDisposition, OutageTelemetryBatchStats]:
        """Validate, deduplicate, enrich, bulk-upsert, and fan-out one outage micro-batch."""
        if not messages:
            return (
                BatchDisposition.ack_all(),
                OutageTelemetryBatchStats(
                    received_count=0, upserted_count=0, published_count=0, rejected_count=0
                ),
            )

        received_at_utc = self._clock().astimezone(UTC)
        resolved_topic = source_topic or messages[0].topic
        batch_dedup_key, batch_trace_id, external_corr_id = derive_batch_identity(
            messages,
            source_topic=resolved_topic,
            explicit_correlation_id=correlation_id,
            explicit_trace_id=trace_id,
        )
        parsed_entries, snapshots, rejected_tokens = decode_outage_messages(
            messages, correlation_id=external_corr_id or batch_trace_id
        )

        if not parsed_entries:
            quarantined_audit, audit_err = await persist_initial_batch_audit(
                raw_event_repo=self._raw_event_repo,
                object_storage=self._object_storage,
                external_dedup_key=batch_dedup_key,
                correlation_id=external_corr_id,
                trace_id=batch_trace_id,
                source_topic=resolved_topic,
                source_system=_DEFAULT_STREAM_SOURCE_SYSTEM,
                inbound_events=(),
                received_count=len(messages),
                rejected_count=len(rejected_tokens),
                received_at_utc=received_at_utc,
            )
            ctx = _BatchRunContext(
                batch_dedup_key=batch_dedup_key,
                trace_id=(
                    quarantined_audit.trace_id
                    if quarantined_audit is not None and quarantined_audit.trace_id
                    else batch_trace_id
                ),
                external_correlation_id=external_corr_id,
                source_topic=resolved_topic,
                received_at_utc=received_at_utc,
                received_count=len(messages),
                rejected_count=len(rejected_tokens),
            )
            if audit_err is not None:
                return _nack_result(ctx)
            retry_obs = await self._finalize_observability(
                quarantined_audit, ctx, persisted_records=(), published_count=0
            )
            if retry_obs:
                return _nack_result(ctx)
            return (
                disposition_for_rejected(rejected_tokens),
                OutageTelemetryBatchStats(
                    received_count=ctx.received_count,
                    upserted_count=0,
                    published_count=0,
                    rejected_count=ctx.rejected_count,
                ),
            )

        deduped_events, conflict_tokens = deduplicate_events(
            parsed_entries, correlation_id=external_corr_id or batch_trace_id
        )
        rejected_tokens.extend(conflict_tokens)
        distinct_vendors = sorted({ev.hes_vendor for _, ev in parsed_entries})
        batch_source_system = (
            distinct_vendors[0] if len(distinct_vendors) == 1 else _MULTI_VENDOR_SOURCE_SYSTEM
        )
        initial_audit, audit_err = await persist_initial_batch_audit(
            raw_event_repo=self._raw_event_repo,
            object_storage=self._object_storage,
            external_dedup_key=batch_dedup_key,
            correlation_id=external_corr_id,
            trace_id=batch_trace_id,
            source_topic=resolved_topic,
            source_system=batch_source_system,
            inbound_events=snapshots,
            received_count=len(messages),
            rejected_count=len(rejected_tokens),
            received_at_utc=received_at_utc,
        )
        ctx = _BatchRunContext(
            batch_dedup_key=batch_dedup_key,
            trace_id=(
                initial_audit.trace_id
                if initial_audit is not None and initial_audit.trace_id
                else batch_trace_id
            ),
            external_correlation_id=external_corr_id,
            source_topic=resolved_topic,
            received_at_utc=received_at_utc,
            received_count=len(messages),
            rejected_count=len(rejected_tokens),
        )
        if audit_err is not None:
            return _nack_result(ctx)

        records, build_err = await enrich_and_build_meter_events(
            deduped_events,
            meter_asset_repo=self._meter_asset_repo,
            correlation_id=ctx.external_correlation_id,
            trace_id=ctx.trace_id,
        )
        if build_err is not None:
            return await self._nack_with_audit(
                initial_audit, ctx, persisted_records=(), published_count=0, error=build_err
            )

        persisted, upsert_err = await bulk_upsert_meter_events(
            records,
            meter_event_repo=self._meter_event_repo,
            correlation_id=ctx.external_correlation_id,
        )
        if upsert_err is not None:
            return await self._nack_with_audit(
                initial_audit, ctx, persisted_records=(), published_count=0, error=upsert_err
            )

        published_count, first_err = await publish_open_outages_to_oms(
            persisted,
            oms_publisher=self._oms_publisher,
            correlation_id=ctx.external_correlation_id,
            trace_id=ctx.trace_id,
        )
        if first_err is not None:
            return await self._nack_with_audit(
                initial_audit,
                ctx,
                persisted_records=persisted,
                published_count=published_count,
                error=first_err,
            )

        retry_obs = await self._finalize_observability(
            initial_audit, ctx, persisted_records=persisted, published_count=published_count
        )
        if retry_obs:
            return _nack_result(ctx, upserted_count=len(persisted), published_count=published_count)

        logger.info(
            "outage_telemetry_direct_batch_processed",
            trace_id=ctx.trace_id,
            correlation_id=ctx.external_correlation_id,
            batch_dedup_key=ctx.batch_dedup_key,
            received_count=ctx.received_count,
            upserted_count=len(persisted),
            published_count=published_count,
            rejected_count=ctx.rejected_count,
        )
        return (
            disposition_for_rejected(rejected_tokens),
            OutageTelemetryBatchStats(
                received_count=ctx.received_count,
                upserted_count=len(persisted),
                published_count=published_count,
                rejected_count=ctx.rejected_count,
            ),
        )

    async def _finalize_observability(
        self,
        audit_entry: RawEventAudit | None,
        ctx: _BatchRunContext,
        *,
        persisted_records: Sequence[MeterEvent],
        published_count: int,
        error: DomainError | None = None,
    ) -> bool:
        audit_err = await finalize_batch_audit(
            audit_entry,
            raw_event_repo=self._raw_event_repo,
            correlation_id=ctx.external_correlation_id or ctx.trace_id,
            received_count=ctx.received_count,
            processed_count=len(persisted_records),
            rejected_count=ctx.rejected_count,
            published_count=published_count,
            received_at_utc=ctx.received_at_utc,
            clock=self._clock,
            failure_error=error,
        )
        retry_links = await persist_outage_stream_trace(
            trace_repo=self._trace_repo,
            trace_record_link_repo=self._trace_record_link_repo,
            trace_id=ctx.trace_id,
            correlation_id=ctx.external_correlation_id,
            source_topic=ctx.source_topic,
            audit_entry=audit_entry,
            persisted_records=persisted_records,
            received_count=ctx.received_count,
            published_count=published_count,
            rejected_count=ctx.rejected_count,
            completed_at_utc=max(self._clock().astimezone(UTC), ctx.received_at_utc),
            failure_error=error,
        )
        return audit_err is not None or retry_links

    async def _nack_with_audit(
        self,
        audit_entry: RawEventAudit | None,
        ctx: _BatchRunContext,
        *,
        persisted_records: Sequence[MeterEvent],
        published_count: int,
        error: DomainError,
    ) -> tuple[BatchDisposition, OutageTelemetryBatchStats]:
        await self._finalize_observability(
            audit_entry,
            ctx,
            persisted_records=persisted_records,
            published_count=published_count,
            error=error,
        )
        return _nack_result(
            ctx, upserted_count=len(persisted_records), published_count=published_count
        )


__all__ = ["OutageTelemetryStreamHandler"]
