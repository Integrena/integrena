"""RawEventAudit persistence and Claim-Check spill helpers for ConnectionEntitySync."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from datetime import UTC, datetime

import structlog

from audit import (
    INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES,
    RawEventAudit,
    RawEventAuditRepositoryPort,
    RawEventStatus,
)
from connections import ConnectionEntityConfig, ConnectionSpec, SyncRun
from energy.use_cases.master_data_sync.connection_sync_activities.run_lifecycle import (
    SyncRunLifecycle,
)
from security import scrub_string_value
from seedwork import JsonDict
from storage import ObjectStoragePort, StorageLayer
from temporal.errors import raise_temporal_for_domain_error

logger = structlog.get_logger(__name__)


async def mark_raw_event_normalized(
    raw_event: RawEventAudit,
    *,
    raw_event_repo: RawEventAuditRepositoryPort | None,
    clock: Callable[[], datetime],
) -> None:
    if raw_event_repo is None or not raw_event.can_transition_to(RawEventStatus.NORMALIZED):
        return
    norm_res = raw_event.mark_normalized(processed_at_utc=clock().astimezone(UTC))
    if norm_res.is_ok:
        save_raw_res = await raw_event_repo.save(norm_res.unwrap())
        if save_raw_res.is_err:
            raw_err = save_raw_res.unwrap_err()
            logger.error(
                "connection_entity_raw_event_status_save_failed",
                raw_event_id=raw_event.id,
                error_code=raw_err.code,
                error_message=scrub_string_value(raw_err.message),
            )


async def persist_page_raw_audit(
    *,
    run: SyncRun,
    connection: ConnectionSpec,
    entity: ConnectionEntityConfig,
    prior_cursor: str | None,
    records: tuple[JsonDict, ...],
    correlation_id: str,
    now_utc: datetime,
    records_fetched: int,
    records_synced: int,
    records_failed: int,
    raw_event_repo: RawEventAuditRepositoryPort | None,
    object_storage: ObjectStoragePort | None,
    lifecycle: SyncRunLifecycle,
    clock: Callable[[], datetime],
) -> RawEventAudit | None:
    if raw_event_repo is None or not records:
        return None
    envelope: JsonDict = {
        "connection_id": connection.id,
        "entity_name": entity.source_entity_name,
        "canonical_entity_type": entity.canonical_entity_type,
        "cursor": prior_cursor,
        "records": list(records),
    }
    encoded_bytes = json.dumps(envelope, sort_keys=True, separators=(",", ":")).encode("utf-8")
    byte_len = len(encoded_bytes)
    sha256_hex = hashlib.sha256(encoded_bytes).hexdigest()
    cursor_token = hashlib.sha256(f"{prior_cursor or 'start'}:{sha256_hex}".encode()).hexdigest()[
        :16
    ]
    dedup_key = f"{run.id}:{cursor_token}"
    existing_audit = await raw_event_repo.get_by_dedup_key(
        source_system=connection.slug,
        event_type=entity.canonical_entity_type,
        external_dedup_key=dedup_key,
    )
    if existing_audit is not None:
        return existing_audit

    inline_json: JsonDict | None = envelope
    spilled_uri: str | None = None
    if byte_len > INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES:
        if object_storage is None:
            await lifecycle.fail_run_and_raise(
                run,
                code="OBJECT_STORAGE_UNAVAILABLE",
                message=(
                    f"Sync page payload ({byte_len} bytes) exceeds inline limit "
                    "and ObjectStoragePort is not configured."
                ),
                records_fetched=records_fetched,
                records_synced=records_synced,
                records_failed=records_failed,
            )
        put_res = await object_storage.put_partitioned(
            layer=StorageLayer.CLAIM_CHECK,
            stream_name=f"conn-{connection.slug}",
            batch_id=f"{run.id}-{cursor_token}",
            data=encoded_bytes,
            extension="json",
            content_type="application/json",
            partition_date_utc=now_utc,
        )
        if put_res.is_err:
            put_err = put_res.unwrap_err()
            if not put_err.retryable:
                await lifecycle.fail_run_and_raise(
                    run,
                    code=put_err.code,
                    message=put_err.message,
                    records_fetched=records_fetched,
                    records_synced=records_synced,
                    records_failed=records_failed,
                )
            raise_temporal_for_domain_error(put_err)
        spilled_uri = put_res.unwrap()
        inline_json = None

    raw_res = RawEventAudit.received(
        source_system=connection.slug,
        event_type=entity.canonical_entity_type,
        payload_sha256=sha256_hex,
        payload_bytes=byte_len,
        received_at_utc=clock().astimezone(UTC),
        external_dedup_key=dedup_key,
        trace_id=run.trace_id,
        correlation_id=correlation_id,
        http_status_code=200,
        request_payload_json=inline_json,
        bronze_uri=spilled_uri,
    )
    if raw_res.is_err:
        raw_err = raw_res.unwrap_err()
        await lifecycle.fail_run_and_raise(
            run,
            code=raw_err.code,
            message=raw_err.message,
            records_fetched=records_fetched,
            records_synced=records_synced,
            records_failed=records_failed,
        )
    save_raw = await raw_event_repo.save(raw_res.unwrap())
    if save_raw.is_err:
        save_err = save_raw.unwrap_err()
        if not save_err.retryable:
            await lifecycle.fail_run_and_raise(
                run,
                code=save_err.code,
                message=save_err.message,
                records_fetched=records_fetched,
                records_synced=records_synced,
                records_failed=records_failed,
            )
        raise_temporal_for_domain_error(save_err)
    return save_raw.unwrap()
