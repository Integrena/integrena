"""Micro-batch SyncRun, TraceRecordLink, TraceEvent, and RawEventAudit persistence helpers."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime

import structlog

from audit import RawEventAudit, RawEventAuditRepositoryPort
from connections import (
    ConnectionEntityConfig,
    ConnectionRepositoryPort,
    ConnectionSpec,
    ExecutionEngine,
    IngestedRecordRef,
    SyncRun,
    SyncRunRepositoryPort,
    SyncTriggerType,
)
from security import scrub_string_value
from seedwork import generate_id
from strace import (
    TRACE_EVENT_ID_PREFIX,
    TraceEvent,
    TraceEventType,
    TraceRecordLink,
    TraceRecordLinkRepositoryPort,
    TraceRepositoryPort,
)

logger = structlog.get_logger(__name__)

WEBHOOK_RECORD_INGEST_FAILED_CODE = "WEBHOOK_RECORD_INGEST_FAILED"
WEBHOOK_STREAM_ACTOR = "worker.webhook_stream"


async def mark_raw_event_normalized(
    raw_event_repo: RawEventAuditRepositoryPort,
    raw_event: RawEventAudit,
    now_utc: datetime,
) -> bool:
    """Transition a RawEventAudit row to NORMALIZED; returns True when caller must NACK/retry."""
    norm_res = raw_event.mark_normalized(processed_at_utc=now_utc)
    if norm_res.is_err:
        err = norm_res.unwrap_err()
        logger.error(
            "webhook_stream_raw_event_normalize_transition_failed",
            raw_event_id=raw_event.id,
            error_code=err.code,
            error=scrub_string_value(err.message),
        )
        return False
    save_res = await raw_event_repo.save(norm_res.unwrap())
    if save_res.is_err:
        err = save_res.unwrap_err()
        logger.error(
            "webhook_stream_raw_event_normalize_save_failed",
            raw_event_id=raw_event.id,
            retryable=err.retryable,
            error_code=err.code,
            error=scrub_string_value(err.message),
        )
        return bool(err.retryable)
    return False


async def mark_raw_event_failed(
    raw_event_repo: RawEventAuditRepositoryPort,
    raw_event: RawEventAudit,
    reason: str,
    now_utc: datetime,
) -> bool:
    """Transition a RawEventAudit row to FAILED; returns True when caller must NACK/retry."""
    fail_res = raw_event.mark_failed(
        error_code=WEBHOOK_RECORD_INGEST_FAILED_CODE,
        processed_at_utc=now_utc,
        http_status_code=422,
        response_payload_json={"error": reason[:512]},
    )
    if fail_res.is_err:
        err = fail_res.unwrap_err()
        logger.error(
            "webhook_stream_raw_event_fail_transition_failed",
            raw_event_id=raw_event.id,
            error_code=err.code,
            error=scrub_string_value(err.message),
        )
        return False
    save_res = await raw_event_repo.save(fail_res.unwrap())
    if save_res.is_err:
        err = save_res.unwrap_err()
        logger.error(
            "webhook_stream_raw_event_fail_save_failed",
            raw_event_id=raw_event.id,
            retryable=err.retryable,
            error_code=err.code,
            error=scrub_string_value(err.message),
        )
        return bool(err.retryable)
    return False


async def finalize_webhook_batch_observability(
    *,
    connection_repo: ConnectionRepositoryPort,
    sync_run_repo: SyncRunRepositoryPort,
    trace_repo: TraceRepositoryPort | None,
    trace_record_link_repo: TraceRecordLinkRepositoryPort | None,
    connection: ConnectionSpec,
    entity: ConnectionEntityConfig,
    batch_trace_id: str,
    batch_corr_id: str,
    records_fetched: int,
    records_synced: int,
    records_failed: int,
    superseded_count: int,
    first_error: str | None,
    ingested_links: Sequence[tuple[str, IngestedRecordRef]],
    started_at_utc: datetime,
    completed_at_utc: datetime,
) -> bool:
    """Persist micro-batch SyncRun(STREAM_DIRECT), trace_record_links, TraceEvent, and progress.

    Returns ``True`` when a retryable database failure occurs so the caller NACKs the Kafka batch.
    """
    completed_at = completed_at_utc.astimezone(UTC)
    queued = SyncRun.queued(
        connection_entity_id=entity.id,
        trigger_type=SyncTriggerType.WEBHOOK,
        correlation_id=batch_corr_id,
        trace_id=batch_trace_id,
        sync_strategy=entity.sync_strategy,
        execution_engine=ExecutionEngine.STREAM_DIRECT,
        temporal_workflow_id=None,
        now_utc=started_at_utc,
    ).mark_running()
    if records_failed == 0:
        final_run = queued.mark_completed(
            records_fetched=records_fetched,
            records_synced=records_synced,
            records_failed=0,
            completed_at_utc=completed_at,
        )
        trace_ev_type = TraceEventType.COMPLETED
    elif records_synced > 0:
        final_run = queued.mark_partial(
            error_detail=first_error or "Some webhook records failed validation.",
            records_fetched=records_fetched,
            records_synced=records_synced,
            records_failed=records_failed,
            completed_at_utc=completed_at,
        )
        trace_ev_type = TraceEventType.COMPLETED
    else:
        final_run = queued.mark_failed(
            error_detail=first_error or "All webhook records failed validation.",
            records_fetched=records_fetched,
            records_synced=0,
            records_failed=records_failed,
            completed_at_utc=completed_at,
        )
        trace_ev_type = TraceEventType.FAILED

    save_run_res = await sync_run_repo.save_run(final_run)
    if save_run_res.is_err:
        err = save_run_res.unwrap_err()
        logger.error(
            "webhook_stream_sync_run_save_failed",
            sync_run_id=final_run.id,
            retryable=err.retryable,
            error_code=err.code,
            error=scrub_string_value(err.message),
        )
        if err.retryable:
            return True

    if trace_record_link_repo is not None and ingested_links:
        links: list[TraceRecordLink] = []
        seen_pairs: set[tuple[str, str, str]] = set()
        for item_trace_id, ref in ingested_links:
            for target_trace in (batch_trace_id, item_trace_id):
                key = (target_trace, ref.entity_key, ref.record_id)
                if key in seen_pairs:
                    continue
                seen_pairs.add(key)
                links.append(
                    TraceRecordLink.create(
                        trace_id=target_trace,
                        entity_key=ref.entity_key,
                        record_id=ref.record_id,
                        display_key=ref.display_key,
                        secondary_key=ref.secondary_key,
                        summary=ref.summary,
                        status=ref.status,
                        created_at_utc=completed_at,
                    )
                )
        link_res = await trace_record_link_repo.bulk_upsert(links)
        if link_res.is_err:
            err = link_res.unwrap_err()
            logger.error(
                "webhook_stream_trace_links_upsert_failed",
                trace_id=batch_trace_id,
                retryable=err.retryable,
                error_code=err.code,
                error=scrub_string_value(err.message),
            )
            if err.retryable:
                return True

    if trace_repo is not None:
        ev = TraceEvent(
            id=generate_id(TRACE_EVENT_ID_PREFIX),
            trace_id=batch_trace_id,
            original_trace_id=batch_trace_id,
            correlation_id=batch_corr_id,
            event_type=trace_ev_type.value,
            actor=WEBHOOK_STREAM_ACTOR,
            created_at=completed_at,
            metadata={
                "sync_run_id": final_run.id,
                "connection_id": connection.id,
                "connection_entity_id": entity.id,
                "execution_engine": ExecutionEngine.STREAM_DIRECT.value,
                "records_fetched": records_fetched,
                "records_synced": records_synced,
                "records_failed": records_failed,
                "records_coalesced": superseded_count,
            },
        )
        trace_res = await trace_repo.save_trace_event(ev)
        if trace_res.is_err:
            err = trace_res.unwrap_err()
            logger.error(
                "webhook_stream_trace_event_save_failed",
                trace_id=batch_trace_id,
                error_code=err.code,
                error=scrub_string_value(err.message),
            )

    if records_synced > 0:
        prog_res = await connection_repo.record_entity_sync_progress(
            entity_id=entity.id,
            checkpoint_cursor=entity.checkpoint_cursor,
            records_synced_delta=records_synced,
            synced_at_utc=completed_at,
        )
        if prog_res.is_err:
            err = prog_res.unwrap_err()
            logger.error(
                "webhook_stream_entity_progress_update_failed",
                entity_id=entity.id,
                retryable=err.retryable,
                error_code=err.code,
                error=scrub_string_value(err.message),
            )
            if err.retryable:
                return True
    return False


__all__ = [
    "WEBHOOK_RECORD_INGEST_FAILED_CODE",
    "WEBHOOK_STREAM_ACTOR",
    "finalize_webhook_batch_observability",
    "mark_raw_event_failed",
    "mark_raw_event_normalized",
]
