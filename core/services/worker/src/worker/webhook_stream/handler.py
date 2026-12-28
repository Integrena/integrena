"""Platform-owned coalesced micro-batch consumer for Kafka-first DATA webhooks (zero Temporal)."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import UTC, datetime

import structlog

from audit import RawEventAuditRepositoryPort
from connections import (
    ConnectionEntityConfig,
    ConnectionRepositoryPort,
    ConnectionSpec,
    EntityRecordIngestorPort,
    EntityRecordIngestorRegistry,
    IngestedRecordRef,
    SyncRunRepositoryPort,
)
from pubsub import (
    BatchDisposition,
    BatchMessageHandler,
    ConsumerVerdict,
    ReceivedMessage,
    data_webhook_ingress_topic_for,
)
from runtime import CallableRef, StreamTriggerSpec
from runtime.worker import RuntimeContext
from security import scrub_string_value
from seedwork import TRACE_ID_PREFIX, generate_id, utc_now
from storage import ObjectStoragePort
from strace import TraceRecordLinkRepositoryPort, TraceRepositoryPort
from temporal import StreamDispatchMode
from webhooks import DataWebhookEnvelope
from worker.stream_tenancy import extract_valid_tenant_id
from worker.webhook_stream._audit_loader import (
    FramePrepStatus,
    PreparedWebhookFrame,
    prepare_and_audit_frame,
)
from worker.webhook_stream._observability import (
    finalize_webhook_batch_observability,
    mark_raw_event_failed,
    mark_raw_event_normalized,
)
from worker.webhook_stream.coalescer import (
    CoalescedRecordItem,
    coalesce_and_sort_records,
    extract_natural_key,
    extract_record_timestamp_epoch,
)

logger = structlog.get_logger(__name__)

PLATFORM_WEBHOOK_DATA_TRIGGER_NAME = "platform_webhook_data_ingress"
PLATFORM_WEBHOOK_DATA_CONSUMER_GROUP = "integrena-webhook-data-ingress"


def build_platform_webhook_data_trigger(*, app_slug: str | None = None) -> StreamTriggerSpec:
    """Build the canonical platform-owned DIRECT_INGEST trigger, scoped per app_slug in multi-app cells."""
    topic = data_webhook_ingress_topic_for(app_slug)
    clean_app = (app_slug or "").strip().lower()
    group_id = (
        f"{PLATFORM_WEBHOOK_DATA_CONSUMER_GROUP}-{clean_app}"
        if clean_app and clean_app != "platform"
        else PLATFORM_WEBHOOK_DATA_CONSUMER_GROUP
    )
    return StreamTriggerSpec(
        trigger_name=PLATFORM_WEBHOOK_DATA_TRIGGER_NAME,
        topic=topic,
        consumer_group=group_id,
        dispatch_mode=StreamDispatchMode.DIRECT_INGEST,
        direct_handler_factory=CallableRef(
            "worker.webhook_stream.handler", "build_platform_webhook_data_handler"
        ),
        max_batch_size=500,
        max_batch_wait_ms=250,
    )


class WebhookDataStreamHandler:
    """Coalescing micro-batch consumer persisting untouched RawEventAudit + canonical rows + SyncRun."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort,
        sync_run_repo: SyncRunRepositoryPort,
        raw_event_repo: RawEventAuditRepositoryPort,
        entity_ingestors: EntityRecordIngestorRegistry,
        object_storage: ObjectStoragePort | None = None,
        trace_repo: TraceRepositoryPort | None = None,
        trace_record_link_repo: TraceRecordLinkRepositoryPort | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._connections = connection_repo
        self._sync_runs = sync_run_repo
        self._raw_events = raw_event_repo
        self._ingestors = entity_ingestors
        self._storage = object_storage
        self._traces = trace_repo
        self._trace_links = trace_record_link_repo
        self._clock = clock

    async def handle_batch(self, messages: Sequence[ReceivedMessage]) -> BatchDisposition:
        """Process one Kafka micro-batch with per-frame poison isolation and transient DB NACK."""
        if not messages:
            return BatchDisposition.ack_all()

        verdicts: dict[str, ConsumerVerdict] = {}
        grouped: dict[tuple[str, str], list[tuple[ReceivedMessage, DataWebhookEnvelope]]] = {}
        for msg in messages:
            env_res = DataWebhookEnvelope.from_wire_bytes(msg.payload_bytes)
            if env_res.is_err:
                logger.error(
                    "webhook_stream_corrupt_envelope_rejected",
                    topic=msg.topic,
                    offset=msg.offset,
                    error=scrub_string_value(env_res.unwrap_err().message),
                )
                verdicts[msg.ack_token] = ConsumerVerdict.REJECT
                continue
            envelope = env_res.unwrap()
            header_tenant = extract_valid_tenant_id(msg.headers)
            if header_tenant is not None and (envelope.tenant_id or "").strip() != header_tenant:
                logger.error(
                    "webhook_stream_tenant_spoof_rejected",
                    trace_id=envelope.trace_id,
                    header_tenant=header_tenant,
                )
                verdicts[msg.ack_token] = ConsumerVerdict.REJECT
                continue
            grouped.setdefault((envelope.connection_id, envelope.entity_id), []).append(
                (msg, envelope)
            )

        now_utc = self._clock().astimezone(UTC)
        for (connection_id, entity_id), frame_pairs in grouped.items():
            retry_all = await self._process_entity_group(
                connection_id=connection_id,
                entity_id=entity_id,
                frame_pairs=frame_pairs,
                verdicts=verdicts,
                now_utc=now_utc,
            )
            if retry_all:
                return BatchDisposition.nack_all()

        if all(v is ConsumerVerdict.ACK for v in verdicts.values()) and len(verdicts) == len(
            messages
        ):
            return BatchDisposition.ack_all()
        return BatchDisposition.with_overrides(
            default_verdict=ConsumerVerdict.ACK, overrides=verdicts
        )

    async def _process_entity_group(
        self,
        *,
        connection_id: str,
        entity_id: str,
        frame_pairs: Sequence[tuple[ReceivedMessage, DataWebhookEnvelope]],
        verdicts: dict[str, ConsumerVerdict],
        now_utc: datetime,
    ) -> bool:
        connection = await self._connections.get_by_id(connection_id)
        entity = await self._connections.get_entity_by_id(entity_id)
        if connection is None or entity is None or entity.connection_id != connection.id:
            for msg, _ in frame_pairs:
                verdicts[msg.ack_token] = ConsumerVerdict.REJECT
            return False

        ingestor = self._ingestors.resolve(entity.canonical_entity_type)
        if ingestor is None:
            logger.error(
                "webhook_stream_missing_entity_ingestor",
                connection_id=connection_id,
                canonical_entity_type=entity.canonical_entity_type,
            )
            for msg, _ in frame_pairs:
                verdicts[msg.ack_token] = ConsumerVerdict.REJECT
            return False

        ready_frames: list[PreparedWebhookFrame] = []
        for msg, env in frame_pairs:
            prep = await prepare_and_audit_frame(
                ack_token=msg.ack_token,
                envelope=env,
                raw_event_repo=self._raw_events,
                object_storage=self._storage,
                now_utc=now_utc,
            )
            if prep.status is FramePrepStatus.RETRY_NACK:
                return True
            if prep.status is FramePrepStatus.DUPLICATE_ACK:
                verdicts[msg.ack_token] = ConsumerVerdict.ACK
                continue
            if prep.status is FramePrepStatus.REJECT_DLQ:
                verdicts[msg.ack_token] = ConsumerVerdict.REJECT
                continue
            ready_frames.append(prep)

        if not ready_frames:
            return False

        return await self._ingest_prepared_group(
            connection=connection,
            entity=entity,
            ingestor=ingestor,
            ready_frames=ready_frames,
            verdicts=verdicts,
            now_utc=now_utc,
        )

    async def _ingest_prepared_group(
        self,
        *,
        connection: ConnectionSpec,
        entity: ConnectionEntityConfig,
        ingestor: EntityRecordIngestorPort,
        ready_frames: Sequence[PreparedWebhookFrame],
        verdicts: dict[str, ConsumerVerdict],
        now_utc: datetime,
    ) -> bool:
        items: list[CoalescedRecordItem] = []
        seq = 0
        for frame in ready_frames:
            if frame.raw_event is None:
                continue
            corr = frame.envelope.correlation_id or frame.envelope.trace_id
            for rec in frame.records:
                seq += 1
                items.append(
                    CoalescedRecordItem(
                        ack_token=frame.ack_token,
                        raw_event_id=frame.raw_event.id,
                        trace_id=frame.envelope.trace_id,
                        correlation_id=corr,
                        record=rec,
                        natural_key=extract_natural_key(rec),
                        updated_at_epoch=extract_record_timestamp_epoch(
                            rec, fallback_utc=frame.envelope.received_at_utc
                        ),
                        sequence_no=seq,
                    )
                )

        coalesced = coalesce_and_sort_records(items)
        batch_trace_id = (
            ready_frames[0].envelope.trace_id
            if len(ready_frames) == 1
            else generate_id(TRACE_ID_PREFIX)
        )
        batch_corr_id = ready_frames[0].envelope.correlation_id or batch_trace_id

        failed_tokens: dict[str, str] = {}
        ingested_links: list[tuple[str, IngestedRecordRef]] = []
        records_synced = 0
        records_failed = 0
        first_error: str | None = None

        for winner in coalesced.winners:
            candidates = (
                (winner, *coalesced.fallbacks_by_key.get(winner.natural_key, ()))
                if winner.natural_key is not None
                else (winner,)
            )
            for item in candidates:
                res = await ingestor.ingest_record(
                    record=item.record,
                    correlation_id=item.correlation_id,
                    now_utc=now_utc,
                    source_connection_id=connection.id,
                    source_event_id=item.raw_event_id,
                )
                if res.is_ok:
                    records_synced += 1
                    ingested_links.append((item.trace_id, res.unwrap()))
                    break
                err = res.unwrap_err()
                if err.retryable:
                    logger.warning(
                        "webhook_stream_retryable_db_error_nack",
                        connection_id=connection.id,
                        error_code=err.code,
                    )
                    return True
                records_failed += 1
                safe_msg = f"{err.code}: {scrub_string_value(err.message)}"
                first_error = first_error or safe_msg
                failed_tokens.setdefault(item.ack_token, safe_msg)

        for frame in ready_frames:
            err_msg = failed_tokens.get(frame.ack_token)
            verdicts[frame.ack_token] = (
                ConsumerVerdict.REJECT if err_msg is not None else ConsumerVerdict.ACK
            )
            if frame.raw_event is None:
                continue
            retry_audit = (
                await mark_raw_event_failed(self._raw_events, frame.raw_event, err_msg, now_utc)
                if err_msg is not None
                else await mark_raw_event_normalized(self._raw_events, frame.raw_event, now_utc)
            )
            if retry_audit:
                return True

        return await finalize_webhook_batch_observability(
            connection_repo=self._connections,
            sync_run_repo=self._sync_runs,
            trace_repo=self._traces,
            trace_record_link_repo=self._trace_links,
            connection=connection,
            entity=entity,
            batch_trace_id=batch_trace_id,
            batch_corr_id=batch_corr_id,
            records_fetched=len(items),
            records_synced=records_synced,
            records_failed=records_failed,
            superseded_count=coalesced.superseded_count,
            first_error=first_error,
            ingested_links=ingested_links,
            started_at_utc=now_utc,
            completed_at_utc=self._clock().astimezone(UTC),
        )


def build_platform_webhook_data_handler(context: RuntimeContext) -> BatchMessageHandler:
    """Factory referenced by ``PLATFORM_WEBHOOK_DATA_TRIGGER`` for DIRECT_INGEST stream execution."""
    if context.entity_ingestors is None:
        raise RuntimeError("RuntimeContext.entity_ingestors must be populated for DATA webhooks.")
    return WebhookDataStreamHandler(
        connection_repo=context.connection_repo,
        sync_run_repo=context.sync_run_repo,
        raw_event_repo=context.raw_event_repo,
        entity_ingestors=context.entity_ingestors,
        object_storage=context.object_storage,
        trace_repo=context.trace_repo,
        trace_record_link_repo=context.trace_record_link_repo,
        clock=context.clock,
    ).handle_batch


__all__ = [
    "PLATFORM_WEBHOOK_DATA_CONSUMER_GROUP",
    "PLATFORM_WEBHOOK_DATA_TRIGGER_NAME",
    "WebhookDataStreamHandler",
    "build_platform_webhook_data_handler",
    "build_platform_webhook_data_trigger",
]
