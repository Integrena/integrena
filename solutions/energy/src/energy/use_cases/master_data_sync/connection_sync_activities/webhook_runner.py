"""Webhook Claim-Check loading and ingestion for ConnectionEntitySync."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime

import structlog
from temporalio import activity

from audit import RawEventAuditRepositoryPort
from connections import (
    ConnectionEntityConfig,
    ConnectionRepositoryPort,
    ConnectionSpec,
    SyncRun,
)
from energy.mappers.ingestors import EntityRecordIngestorPort
from energy.use_cases.master_data_sync.connection_sync_activities._batch_ingestor import (
    SyncBatchTotals,
    ingest_record_batch,
)
from energy.use_cases.master_data_sync.connection_sync_activities.page_audit import (
    mark_raw_event_normalized,
)
from energy.use_cases.master_data_sync.connection_sync_activities.run_lifecycle import (
    SyncRunLifecycle,
)
from energy.use_cases.master_data_sync.contracts.connection_entity_sync import (
    ConnectionEntitySyncInput,
)
from seedwork import JsonDict
from storage import ObjectStoragePort
from strace import TraceRecordLinkRepositoryPort
from temporal.errors import raise_temporal_for_domain_error

logger = structlog.get_logger(__name__)


async def execute_webhook_sync(
    *,
    cmd: ConnectionEntitySyncInput,
    run: SyncRun,
    connection: ConnectionSpec,
    entity: ConnectionEntityConfig,
    ingestor: EntityRecordIngestorPort,
    connection_repo: ConnectionRepositoryPort,
    raw_event_repo: RawEventAuditRepositoryPort | None,
    object_storage: ObjectStoragePort | None,
    lifecycle: SyncRunLifecycle,
    totals: SyncBatchTotals,
    now_utc: datetime,
    clock: Callable[[], datetime],
    trace_record_link_repo: TraceRecordLinkRepositoryPort | None = None,
) -> None:
    """Load a webhook Claim-Check payload (inline or spilled) and ingest records."""
    if raw_event_repo is None:
        await lifecycle.fail_run_and_raise(
            run,
            code="RAW_EVENT_REPO_UNAVAILABLE",
            message="RawEventAuditRepositoryPort is required to load webhook Claim-Check payloads.",
        )
    if cmd.raw_event_audit_id is None:
        await lifecycle.fail_run_and_raise(
            run,
            code="RAW_EVENT_NOT_FOUND",
            message="Webhook Claim-Check payload ID is missing.",
        )
    raw_event = await raw_event_repo.get_by_id(cmd.raw_event_audit_id)
    if raw_event is None or (
        raw_event.request_payload_json is None and raw_event.bronze_uri is None
    ):
        await lifecycle.fail_run_and_raise(
            run,
            code="RAW_EVENT_NOT_FOUND",
            message=f"Webhook Claim-Check payload '{cmd.raw_event_audit_id}' was not found.",
        )

    raw_payload = raw_event.request_payload_json
    if raw_payload is None and raw_event.bronze_uri is not None:
        if object_storage is None:
            await lifecycle.fail_run_and_raise(
                run,
                code="OBJECT_STORAGE_UNAVAILABLE",
                message="ObjectStoragePort is required to load spilled Claim-Check payloads.",
            )
        bytes_res = await object_storage.get_bytes(raw_event.bronze_uri)
        if bytes_res.is_err:
            err = bytes_res.unwrap_err()
            if not err.retryable:
                await lifecycle.fail_run_and_raise(run, code=err.code, message=err.message)
            raise_temporal_for_domain_error(err)
        try:
            decoded = json.loads(bytes_res.unwrap().decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            await lifecycle.fail_run_and_raise(
                run,
                code="CORRUPT_RAW_EVENT_PAYLOAD",
                message=(
                    f"Spilled RawEventAudit '{raw_event.id}' contains invalid UTF-8 or JSON: {exc}"
                ),
            )
        if isinstance(decoded, dict):
            raw_payload = decoded
        elif isinstance(decoded, list):
            raw_payload = {"records": decoded}
        else:
            await lifecycle.fail_run_and_raise(
                run,
                code="CORRUPT_RAW_EVENT_PAYLOAD",
                message=(
                    f"Spilled RawEventAudit '{raw_event.id}' must decode to a JSON "
                    f"object or array, got {type(decoded).__name__}."
                ),
            )
    if raw_payload is None:
        await lifecycle.fail_run_and_raise(
            run,
            code="RAW_EVENT_NOT_FOUND",
            message=f"Webhook Claim-Check payload '{cmd.raw_event_audit_id}' is empty.",
        )

    raw_list = raw_payload.get("records")
    malformed_count = 0
    if isinstance(raw_list, list):
        valid_items: list[JsonDict] = []
        for idx, item in enumerate(raw_list):
            if isinstance(item, dict):
                valid_items.append(item)
            else:
                malformed_count += 1
                if totals.first_error is None:
                    totals.first_error = (
                        f"INVALID_WEBHOOK_RECORD: Item at index {idx} must be a JSON object."
                    )
                logger.error(
                    "connection_entity_sync_malformed_webhook_record",
                    connection_id=connection.id,
                    connection_entity_id=entity.id,
                    raw_event_id=raw_event.id,
                    record_index=idx,
                    actual_type=type(item).__name__,
                )
        webhook_records: tuple[JsonDict, ...] = tuple(valid_items)
    else:
        webhook_records = (raw_payload,)

    if activity.in_activity():
        activity.heartbeat(f"webhook:{raw_event.id}:{len(webhook_records)}")

    f_n, s_n, err_n = await ingest_record_batch(
        webhook_records,
        ingestor=ingestor,
        connection=connection,
        entity=entity,
        correlation_id=cmd.correlation_id,
        now_utc=now_utc,
        source_event_id=raw_event.id,
        totals=totals,
        run_trace_id=run.trace_id,
        trace_record_link_repo=trace_record_link_repo,
    )
    f_n += malformed_count
    err_n += malformed_count
    if err_n == 0:
        await mark_raw_event_normalized(raw_event, raw_event_repo=raw_event_repo, clock=clock)
    totals.records_fetched += f_n
    totals.records_synced += s_n
    totals.records_failed += err_n
    prog_res = await connection_repo.record_entity_sync_progress(
        entity_id=entity.id,
        checkpoint_cursor=totals.next_cursor,
        records_synced_delta=s_n,
        synced_at_utc=clock().astimezone(UTC),
    )
    if prog_res.is_err:
        raise_temporal_for_domain_error(prog_res.unwrap_err())
