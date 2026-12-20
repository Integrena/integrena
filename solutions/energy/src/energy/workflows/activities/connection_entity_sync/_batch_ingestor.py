"""Shared canonical record batch ingestion and running counters for ConnectionEntitySync."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

import structlog

from connections import ConnectionEntityConfig, ConnectionSpec
from energy.normalizers.ingestors import EntityRecordIngestorPort
from energy.workflows.activities._errors import raise_for_domain_error
from security import scrub_string_value
from seedwork import JsonDict

logger = structlog.get_logger(__name__)


@dataclass
class SyncBatchTotals:
    """Mutable counters accumulated across webhook or paginated connector sync batches."""

    records_fetched: int = 0
    records_synced: int = 0
    records_failed: int = 0
    first_error: str | None = None
    next_cursor: str | None = None


async def ingest_record_batch(
    batch_records: tuple[JsonDict, ...],
    *,
    ingestor: EntityRecordIngestorPort,
    connection: ConnectionSpec,
    entity: ConnectionEntityConfig,
    correlation_id: str,
    now_utc: datetime,
    source_event_id: str | None,
    totals: SyncBatchTotals,
) -> tuple[int, int, int]:
    """Ingest a batch of raw records through an EntityRecordIngestorPort with error isolation."""
    fetched_n = len(batch_records)
    synced_n = 0
    failed_n = 0
    for rec in batch_records:
        res = await ingestor.ingest_record(
            record=rec,
            correlation_id=correlation_id,
            now_utc=now_utc,
            source_connection_id=connection.id,
            source_event_id=source_event_id,
        )
        if res.is_ok:
            synced_n += 1
        else:
            rec_err = res.unwrap_err()
            if rec_err.retryable is True:
                raise_for_domain_error(rec_err)
            failed_n += 1
            safe_rec_message = scrub_string_value(rec_err.message)
            if totals.first_error is None:
                totals.first_error = f"{rec_err.code}: {safe_rec_message}"
            logger.error(
                "connection_entity_sync_record_failed",
                connection_id=connection.id,
                connection_entity_id=entity.id,
                entity_type=entity.canonical_entity_type,
                error_code=rec_err.code,
                error_message=safe_rec_message,
            )
    return (fetched_n, synced_n, failed_n)
