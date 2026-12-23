"""Thin Critical-tier Temporal activity facade for real-time outage micro-batch ingestion."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import UTC, datetime

import structlog
from temporalio import activity

from audit import RawEventAudit, RawEventAuditRepositoryPort
from energy.domain.models import MeterAssetRepositoryPort, MeterEventRepositoryPort
from energy.use_cases.outage_detection.batch_activities.bronze_audit import (
    finalize_batch_audit,
    persist_initial_batch_audit,
)
from energy.use_cases.outage_detection.batch_activities.meter_event_upserter import (
    bulk_upsert_meter_events,
    deduplicate_events,
    enrich_and_build_meter_events,
    publish_open_outages_to_oms,
)
from energy.use_cases.outage_detection.batch_activities.payload_parser import decode_outage_messages
from energy.use_cases.outage_detection.contracts import ACTIVITY_PROCESS_OUTAGE_BATCH
from energy.use_cases.outage_detection.ports import OmsPublisherPort
from seedwork import DomainError
from storage import ObjectStoragePort
from temporal import (
    ActivityQueueTarget,
    StreamBatchMessageDto,
    StreamBatchWorkflowInput,
    StreamBatchWorkflowOutcome,
    activity_tier,
    raise_temporal_retryable_error,
)
from temporal.errors import raise_temporal_for_domain_error

logger = structlog.get_logger(__name__)


def _utc_now() -> datetime:
    return datetime.now(UTC)


class OutageBatchActivities:
    """Stateless critical-lane activity adapter for bulk outage ingestion and OMS fan-out."""

    def __init__(
        self,
        *,
        meter_asset_repo: MeterAssetRepositoryPort,
        meter_event_repo: MeterEventRepositoryPort,
        oms_publisher: OmsPublisherPort,
        raw_event_repo: RawEventAuditRepositoryPort | None = None,
        object_storage: ObjectStoragePort | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._meter_asset_repo = meter_asset_repo
        self._meter_event_repo = meter_event_repo
        self._oms_publisher = oms_publisher
        self._raw_event_repo = raw_event_repo
        self._object_storage = object_storage
        self._clock: Callable[[], datetime] = clock or _utc_now

    @activity_tier(ActivityQueueTarget.CRITICAL)
    @activity.defn(name=ACTIVITY_PROCESS_OUTAGE_BATCH)
    async def process_outage_batch(
        self, cmd: StreamBatchWorkflowInput
    ) -> StreamBatchWorkflowOutcome:
        """Temporal activity entrypoint executing one micro-batched outage ingestion step."""
        outcome, domain_err = await self._execute_batch(
            cmd.messages,
            correlation_id=cmd.batch_id,
            source_topic=cmd.source_topic,
        )
        if domain_err is not None:
            raise_temporal_for_domain_error(domain_err)
        if outcome.nack_batch:
            raise_temporal_retryable_error(
                code="OUTAGE_BATCH_DELIVERY_FAILED",
                message=outcome.failure_reason
                or "Outage telemetry micro-batch delivery failed; retrying.",
            )
        return outcome

    async def process_batch_messages(
        self,
        messages: Sequence[StreamBatchMessageDto],
        *,
        correlation_id: str | None = None,
        source_topic: str | None = None,
    ) -> StreamBatchWorkflowOutcome:
        """Validate, deduplicate, enrich, bulk-upsert, and fan-out one outage micro-batch."""
        outcome, _ = await self._execute_batch(
            messages,
            correlation_id=correlation_id,
            source_topic=source_topic,
        )
        return outcome

    async def _nack_and_finalize_audit(
        self,
        audit_entry: RawEventAudit | None,
        *,
        correlation_id: str | None,
        received_count: int,
        processed_count: int,
        rejected_count: int,
        published_count: int,
        received_at_utc: datetime,
        error: DomainError,
        fallback_reason: str | None = None,
    ) -> tuple[StreamBatchWorkflowOutcome, DomainError]:
        await finalize_batch_audit(
            audit_entry,
            raw_event_repo=self._raw_event_repo,
            correlation_id=correlation_id,
            received_count=received_count,
            processed_count=processed_count,
            rejected_count=rejected_count,
            published_count=published_count,
            received_at_utc=received_at_utc,
            clock=self._clock,
            failure_error=error,
        )
        return (
            StreamBatchWorkflowOutcome(
                received_count=received_count,
                processed_count=0,
                nack_batch=True,
                failure_reason=error.message or fallback_reason,
            ),
            error,
        )

    async def _execute_batch(
        self,
        messages: Sequence[StreamBatchMessageDto],
        *,
        correlation_id: str | None = None,
        source_topic: str | None = None,
    ) -> tuple[StreamBatchWorkflowOutcome, DomainError | None]:
        if not messages:
            return (StreamBatchWorkflowOutcome(received_count=0, processed_count=0), None)

        received_at_utc = self._clock().astimezone(UTC)
        resolved_topic = source_topic or messages[0].topic
        parsed_entries, snapshots, rejected = decode_outage_messages(
            messages, correlation_id=correlation_id
        )

        if not parsed_entries:
            rejected_tuple = tuple(rejected)
            quarantined_audit = await persist_initial_batch_audit(
                raw_event_repo=self._raw_event_repo,
                object_storage=self._object_storage,
                correlation_id=correlation_id,
                source_topic=resolved_topic,
                source_system="hes_stream",
                inbound_events=(),
                received_count=len(messages),
                rejected_count=len(rejected_tuple),
                received_at_utc=received_at_utc,
            )
            await finalize_batch_audit(
                quarantined_audit,
                raw_event_repo=self._raw_event_repo,
                correlation_id=correlation_id,
                received_count=len(messages),
                processed_count=0,
                rejected_count=len(rejected_tuple),
                published_count=0,
                received_at_utc=received_at_utc,
                clock=self._clock,
            )
            return (
                StreamBatchWorkflowOutcome(
                    received_count=len(messages),
                    processed_count=0,
                    rejected_coordinates=rejected_tuple,
                ),
                None,
            )

        deduped_events, conflict_coords = deduplicate_events(
            parsed_entries, correlation_id=correlation_id
        )
        rejected.extend(conflict_coords)
        rejected_tuple = tuple(rejected)

        distinct_vendors = sorted({ev.hes_vendor for _, ev in parsed_entries})
        batch_source_system = (
            distinct_vendors[0] if len(distinct_vendors) == 1 else "hes_multi_vendor"
        )
        initial_audit = await persist_initial_batch_audit(
            raw_event_repo=self._raw_event_repo,
            object_storage=self._object_storage,
            correlation_id=correlation_id,
            source_topic=resolved_topic,
            source_system=batch_source_system,
            inbound_events=snapshots,
            received_count=len(messages),
            rejected_count=len(rejected_tuple),
            received_at_utc=received_at_utc,
        )

        records, build_err = await enrich_and_build_meter_events(
            deduped_events,
            meter_asset_repo=self._meter_asset_repo,
            correlation_id=correlation_id,
        )
        if build_err is not None:
            return await self._nack_and_finalize_audit(
                initial_audit,
                correlation_id=correlation_id,
                received_count=len(messages),
                processed_count=0,
                rejected_count=len(rejected_tuple),
                published_count=0,
                received_at_utc=received_at_utc,
                error=build_err,
            )

        persisted, upsert_err = await bulk_upsert_meter_events(
            records,
            meter_event_repo=self._meter_event_repo,
            correlation_id=correlation_id,
        )
        if upsert_err is not None:
            return await self._nack_and_finalize_audit(
                initial_audit,
                correlation_id=correlation_id,
                received_count=len(messages),
                processed_count=0,
                rejected_count=len(rejected_tuple),
                published_count=0,
                received_at_utc=received_at_utc,
                error=upsert_err,
            )

        published_count, first_err = await publish_open_outages_to_oms(
            persisted,
            oms_publisher=self._oms_publisher,
            correlation_id=correlation_id,
        )
        if first_err is not None:
            return await self._nack_and_finalize_audit(
                initial_audit,
                correlation_id=correlation_id,
                received_count=len(messages),
                processed_count=len(persisted),
                rejected_count=len(rejected_tuple),
                published_count=published_count,
                received_at_utc=received_at_utc,
                error=first_err,
                fallback_reason="OMS delivery failed for one or more outage groups.",
            )

        await finalize_batch_audit(
            initial_audit,
            raw_event_repo=self._raw_event_repo,
            correlation_id=correlation_id,
            received_count=len(messages),
            processed_count=len(persisted),
            rejected_count=len(rejected_tuple),
            published_count=published_count,
            received_at_utc=received_at_utc,
            clock=self._clock,
        )
        logger.info(
            "outage_telemetry_micro_batch_processed",
            correlation_id=correlation_id,
            received_count=len(messages),
            upserted_count=len(persisted),
            published_count=published_count,
            rejected_count=len(rejected_tuple),
        )
        return (
            StreamBatchWorkflowOutcome(
                received_count=len(messages),
                processed_count=len(persisted),
                rejected_coordinates=rejected_tuple,
            ),
            None,
        )
