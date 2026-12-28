"""Connector pull pagination and canonical ingestor batching for ConnectionEntitySync."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime

import structlog
from temporalio import activity

from audit import RawEventAuditRepositoryPort
from connections import (
    ConnectionEntityConfig,
    ConnectionRepositoryPort,
    ConnectionSpec,
    EntityDiscoveryPort,
    SyncRun,
    SyncRunStatus,
    resolve_connection_auth,
)
from energy.mappers.ingestors import EntityRecordIngestorPort
from energy.use_cases.master_data_sync.connection_sync_activities._batch_ingestor import (
    SyncBatchTotals,
    ingest_record_batch,
)
from energy.use_cases.master_data_sync.connection_sync_activities.page_audit import (
    mark_raw_event_normalized,
    persist_page_raw_audit,
)
from energy.use_cases.master_data_sync.connection_sync_activities.run_lifecycle import (
    SyncRunLifecycle,
)
from energy.use_cases.master_data_sync.contracts.connection_entity_sync import (
    ConnectionEntitySyncInput,
    ConnectionEntitySyncOutcomeDto,
)
from http_client import HttpAuthExpiredError, OAuth2TokenManagerPort
from secret_store import SecretProviderPort
from security import scrub_string_value
from seedwork import Result
from storage import ObjectStoragePort
from strace import TraceEventType, TraceRecordLinkRepositoryPort
from temporal.errors import raise_temporal_for_domain_error

logger = structlog.get_logger(__name__)


@dataclass(frozen=True, slots=True)
class PullSyncChunkResult:
    """Result of one bounded page-fetch chunk inside ``execute_pull_sync``."""

    early_failure: ConnectionEntitySyncOutcomeDto | None = None
    has_more: bool = False


async def execute_pull_sync(
    *,
    cmd: ConnectionEntitySyncInput,
    run: SyncRun,
    connection: ConnectionSpec,
    entity: ConnectionEntityConfig,
    ingestor: EntityRecordIngestorPort,
    connection_repo: ConnectionRepositoryPort,
    discovery_connector: EntityDiscoveryPort,
    raw_event_repo: RawEventAuditRepositoryPort | None,
    object_storage: ObjectStoragePort | None,
    secret_provider: SecretProviderPort | None,
    oauth2_token_manager: OAuth2TokenManagerPort | None,
    mtls_configured: bool,
    max_pages_per_run: int,
    lifecycle: SyncRunLifecycle,
    totals: SyncBatchTotals,
    now_utc: datetime,
    clock: Callable[[], datetime],
    trace_record_link_repo: TraceRecordLinkRepositoryPort | None = None,
) -> PullSyncChunkResult:
    """Resolve auth, paginate external connector, audit pages, and ingest records."""
    auth_res = await resolve_connection_auth(
        connection_id=connection.id,
        auth_type=connection.auth_type,
        secret_ref=connection.secret_ref,
        secret_provider=secret_provider,
        oauth2_token_manager=oauth2_token_manager,
        mtls_configured=mtls_configured,
    )
    if auth_res.is_err:
        err = auth_res.unwrap_err()
        safe_message = scrub_string_value(err.message)
        if err.retryable is True:
            logger.warning(
                "connection_entity_sync_auth_retrying",
                connection_id=connection.id,
                connection_entity_id=entity.id,
                sync_run_id=run.id,
                error_code=err.code,
                error_message=safe_message,
            )
            raise_temporal_for_domain_error(err)
        failed_run = run.mark_failed(
            error_detail=f"{err.code}: {safe_message}",
            completed_at_utc=clock().astimezone(UTC),
        )
        await lifecycle.save_failed_run_best_effort(failed_run)
        await lifecycle.emit_trace_event(
            trace_id=failed_run.trace_id,
            correlation_id=failed_run.correlation_id,
            event_type=TraceEventType.FAILED,
            metadata={"sync_run_id": failed_run.id, "error_code": err.code},
        )
        return PullSyncChunkResult(
            early_failure=ConnectionEntitySyncOutcomeDto(
                sync_run_id=failed_run.id,
                connection_id=connection.id,
                connection_entity_id=entity.id,
                status=SyncRunStatus.FAILED.value,
                records_fetched=totals.records_fetched,
                records_synced=totals.records_synced,
                records_failed=totals.records_failed,
                next_cursor=totals.next_cursor,
                error_detail=failed_run.error_detail,
                trace_id=failed_run.trace_id,
            )
        )

    resolved_auth = auth_res.unwrap()
    auth_headers: Mapping[str, str] | None = resolved_auth.headers or None
    oauth2_cfg = resolved_auth.oauth2_config
    active_access_token = resolved_auth.access_token

    has_more = False
    for page_idx in range(max_pages_per_run):
        if activity.in_activity():
            activity.heartbeat(f"page:{page_idx + 1}:cursor:{totals.next_cursor or 'start'}")
        batch_res = await discovery_connector.fetch_entity_batch(
            connection.endpoint_url,
            entity_name=entity.source_entity_name,
            cursor=totals.next_cursor,
            headers=auth_headers,
        )
        if (
            batch_res.is_err
            and isinstance(batch_res.unwrap_err(), HttpAuthExpiredError)
            and oauth2_cfg is not None
            and oauth2_token_manager is not None
            and active_access_token is not None
        ):
            rot_res = await oauth2_token_manager.refresh_if_unchanged(
                oauth2_cfg,
                stale_access_token=active_access_token,
            )
            if rot_res.is_ok:
                rotated = rot_res.unwrap()
                active_access_token = rotated.access_token
                auth_headers = {
                    **(auth_headers or {}),
                    "Authorization": f"{rotated.token_type} {rotated.access_token}",
                }
                batch_res = await discovery_connector.fetch_entity_batch(
                    connection.endpoint_url,
                    entity_name=entity.source_entity_name,
                    cursor=totals.next_cursor,
                    headers=auth_headers,
                )
            else:
                batch_res = Result.fail(rot_res.unwrap_err())
        if batch_res.is_err:
            err = batch_res.unwrap_err()
            safe_message = scrub_string_value(err.message)
            if err.retryable is True:
                logger.warning(
                    "connection_entity_sync_batch_retrying",
                    connection_id=connection.id,
                    connection_entity_id=entity.id,
                    sync_run_id=run.id,
                    cursor=totals.next_cursor,
                    error_code=err.code,
                    error_message=safe_message,
                )
                raise_temporal_for_domain_error(err)
            failed_run = run.mark_failed(
                error_detail=f"{err.code}: {safe_message}",
                records_fetched=totals.records_fetched,
                records_synced=totals.records_synced,
                records_failed=totals.records_failed,
                completed_at_utc=clock().astimezone(UTC),
            )
            await lifecycle.save_failed_run_best_effort(failed_run)
            await lifecycle.emit_trace_event(
                trace_id=failed_run.trace_id,
                correlation_id=failed_run.correlation_id,
                event_type=TraceEventType.FAILED,
                metadata={
                    "sync_run_id": failed_run.id,
                    "error_code": err.code,
                    "records_fetched": totals.records_fetched,
                    "records_synced": totals.records_synced,
                    "records_failed": totals.records_failed,
                },
            )
            return PullSyncChunkResult(
                early_failure=ConnectionEntitySyncOutcomeDto(
                    sync_run_id=failed_run.id,
                    connection_id=connection.id,
                    connection_entity_id=entity.id,
                    status=SyncRunStatus.FAILED.value,
                    records_fetched=totals.records_fetched,
                    records_synced=totals.records_synced,
                    records_failed=totals.records_failed,
                    next_cursor=totals.next_cursor,
                    error_detail=failed_run.error_detail,
                    trace_id=failed_run.trace_id,
                )
            )

        page = batch_res.unwrap()
        prior_cursor = totals.next_cursor
        page_event = await persist_page_raw_audit(
            run=run,
            connection=connection,
            entity=entity,
            prior_cursor=prior_cursor,
            records=page.records,
            correlation_id=cmd.correlation_id,
            now_utc=now_utc,
            records_fetched=totals.records_fetched,
            records_synced=totals.records_synced,
            records_failed=totals.records_failed,
            raw_event_repo=raw_event_repo,
            object_storage=object_storage,
            lifecycle=lifecycle,
            clock=clock,
        )
        f_n, s_n, err_n = await ingest_record_batch(
            page.records,
            ingestor=ingestor,
            connection=connection,
            entity=entity,
            correlation_id=cmd.correlation_id,
            now_utc=now_utc,
            source_event_id=page_event.id if page_event is not None else None,
            totals=totals,
            run_trace_id=run.trace_id,
            trace_record_link_repo=trace_record_link_repo,
        )
        if page_event is not None and err_n == 0:
            await mark_raw_event_normalized(page_event, raw_event_repo=raw_event_repo, clock=clock)
        totals.records_fetched += f_n
        totals.records_synced += s_n
        totals.records_failed += err_n
        if err_n == 0 and page.next_cursor is not None:
            totals.next_cursor = page.next_cursor
        prog_res = await connection_repo.record_entity_sync_progress(
            entity_id=entity.id,
            checkpoint_cursor=totals.next_cursor,
            records_synced_delta=s_n,
            synced_at_utc=clock().astimezone(UTC),
        )
        if prog_res.is_err:
            raise_temporal_for_domain_error(prog_res.unwrap_err())
        if (
            err_n > 0
            or not page.has_more
            or page.next_cursor is None
            or page.next_cursor == prior_cursor
        ):
            has_more = False
            break
        has_more = True
    return PullSyncChunkResult(early_failure=None, has_more=has_more)
