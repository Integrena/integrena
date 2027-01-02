"""Layer-1 PostgreSQL PlatformOpsStorePort adapter (zero vertical solution tables)."""

from __future__ import annotations

import asyncio
from datetime import datetime

import structlog
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from audit import (
    OperatorAuditEntry,
    RawEventAudit,
    RawEventStatus,
    SqlAlchemyAuditLogRepository,
    SqlAlchemyRawEventAuditRepository,
)
from connections import ConnectionsIdPrefix, SqlAlchemySyncRunRepository
from database import SessionProviderPort, run_db_write_result
from delivery_ledger import (
    DeliveryLedgerEntry,
    DeliveryStatus,
    SqlAlchemyDeliveryLedgerRepository,
)
from http_api import (
    MAX_WORKFLOW_BATCH_RECORDS,
    WORKFLOW_PREFIX_SYNC,
    OpsPage,
    PlatformOpsStorePort,
    WorkflowPipelineBatchRecord,
    WorkflowPipelineContext,
    build_sync_run_pipeline_summary,
    extract_workflow_correlation_id,
    strip_tenant_workflow_prefix,
)
from seedwork import DomainError, Result
from strace import (
    SqlAlchemyTraceRecordLinkRepository,
    SqlAlchemyTraceRepository,
    TraceLineageItemDTO,
)

logger = structlog.get_logger(__name__)

_PING_TIMEOUT_SECONDS = 5.0


class SqlAlchemyPlatformOpsStore(PlatformOpsStorePort):
    """Production Layer-1 PostgreSQL operational store using REPEATABLE READ snapshot reads."""

    def __init__(self, *, db_provider: SessionProviderPort) -> None:
        self._db_provider = db_provider

    async def ping(self) -> bool:
        try:
            async with self._db_provider.session() as session:
                await asyncio.wait_for(
                    session.execute(text("SELECT 1")),
                    timeout=_PING_TIMEOUT_SECONDS,
                )
            return True
        except (SQLAlchemyError, OSError, TimeoutError):
            logger.exception("platform_ops_store_ping_failed")
            return False

    async def list_deliveries(
        self,
        *,
        target_system: str | None = None,
        status: DeliveryStatus | str | None = None,
        correlation_id: str | None = None,
        external_ack_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[DeliveryLedgerEntry]:
        async with self._db_provider.read_only_snapshot_session() as session:
            repo = SqlAlchemyDeliveryLedgerRepository(session)
            items = await repo.list_deliveries(
                target_system=target_system,
                status=status,
                correlation_id=correlation_id,
                external_ack_id=external_ack_id,
                from_utc=from_utc,
                to_utc=to_utc,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_deliveries(
                target_system=target_system,
                status=status,
                correlation_id=correlation_id,
                external_ack_id=external_ack_id,
                from_utc=from_utc,
                to_utc=to_utc,
            )
            return OpsPage(items=items, total_count=total)

    async def get_delivery_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None:
        async with self._db_provider.session() as session:
            return await SqlAlchemyDeliveryLedgerRepository(session).get_by_id(delivery_id)

    async def append_audit_log(
        self, entry: OperatorAuditEntry
    ) -> Result[OperatorAuditEntry, DomainError]:
        res = await run_db_write_result(
            self._db_provider,
            lambda s: SqlAlchemyAuditLogRepository(s).append(entry),
        )
        if res.is_err:
            err = res.unwrap_err()
            logger.error(
                "audit_log_append_failed",
                audit_id=entry.id,
                action=entry.action,
                resource_id=entry.resource_id,
                error_code=err.code,
                error_category=err.category.value,
            )
        return res

    async def list_audit_log(
        self,
        *,
        actor_subject: str | None = None,
        action: str | None = None,
        resource_type: str | None = None,
        resource_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> OpsPage[OperatorAuditEntry]:
        async with self._db_provider.read_only_snapshot_session() as session:
            repo = SqlAlchemyAuditLogRepository(session)
            items = await repo.list_recent(
                actor_subject=actor_subject,
                action=action,
                resource_type=resource_type,
                resource_id=resource_id,
                from_utc=from_utc,
                to_utc=to_utc,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_recent(
                actor_subject=actor_subject,
                action=action,
                resource_type=resource_type,
                resource_id=resource_id,
                from_utc=from_utc,
                to_utc=to_utc,
            )
            return OpsPage(items=items, total_count=total)

    async def get_platform_workflow_context(
        self, *, workflow_id: str, workflow_type: str
    ) -> WorkflowPipelineContext:
        """Resolve platform-owned inbound raw event and outbound deliveries for one workflow."""
        _ = workflow_type
        clean_wf = workflow_id.strip()
        if not clean_wf:
            return WorkflowPipelineContext()
        unprefixed_wf = strip_tenant_workflow_prefix(clean_wf)
        corr_id = extract_workflow_correlation_id(clean_wf)

        async with self._db_provider.read_only_snapshot_session() as session:
            delivery_repo = SqlAlchemyDeliveryLedgerRepository(session)
            raw_repo = SqlAlchemyRawEventAuditRepository(session)
            sync_repo = SqlAlchemySyncRunRepository(session)
            link_repo = SqlAlchemyTraceRecordLinkRepository(session)
            trace_repo = SqlAlchemyTraceRepository(session)

            sync_run = None
            if unprefixed_wf.startswith(ConnectionsIdPrefix.SYNC_RUN):
                sync_run = await sync_repo.get_run_by_id(unprefixed_wf)
                if sync_run is not None and sync_run.correlation_id.strip():
                    corr_id = sync_run.correlation_id.strip()
            elif unprefixed_wf.startswith(WORKFLOW_PREFIX_SYNC):
                sync_run = await sync_repo.get_run_by_workflow_id(clean_wf)
                if sync_run is None and unprefixed_wf != clean_wf:
                    sync_run = await sync_repo.get_run_by_workflow_id(unprefixed_wf)
                if sync_run is not None and sync_run.correlation_id.strip():
                    corr_id = sync_run.correlation_id.strip()

            sync_trace_id = (
                sync_run.trace_id.strip()
                if sync_run is not None and sync_run.trace_id and sync_run.trace_id.strip()
                else None
            )
            raw_event = await raw_repo.get_by_trace_id(sync_trace_id) if sync_trace_id else None
            if raw_event is None:
                raw_event = await raw_repo.get_by_trace_id(clean_wf)
            if raw_event is None and corr_id != clean_wf:
                raw_event = await raw_repo.get_by_trace_id(corr_id)
            if raw_event is None:
                raw_event = await raw_repo.get_by_correlation_id(corr_id)
            if raw_event is None and corr_id != clean_wf:
                raw_event = await raw_repo.get_by_correlation_id(clean_wf)
            query_keys: list[str] = [clean_wf]
            if corr_id and corr_id != clean_wf:
                query_keys.append(corr_id)
            if sync_trace_id and sync_trace_id not in query_keys:
                query_keys.append(sync_trace_id)
            if (
                raw_event is not None
                and raw_event.trace_id
                and raw_event.trace_id not in query_keys
            ):
                query_keys.append(raw_event.trace_id)
            deliveries = tuple(
                await delivery_repo.find_matching_queries(tuple(query_keys), limit=50)
            )
            resolved_trace_id = (
                sync_trace_id
                or (raw_event.trace_id if raw_event is not None and raw_event.trace_id else None)
                or next((d.trace_id for d in deliveries if d.trace_id), None)
            )
            resolved_corr_id = (
                (
                    raw_event.correlation_id
                    if raw_event is not None and raw_event.correlation_id
                    else None
                )
                or next((d.correlation_id for d in deliveries if d.correlation_id), None)
                or corr_id
            )
            batch_records: tuple[WorkflowPipelineBatchRecord, ...] = ()
            batch_records_total = 0
            traces: tuple[TraceLineageItemDTO, ...] = ()
            if resolved_trace_id:
                batch_records_total = await link_repo.count_by_trace_id(resolved_trace_id)
                if batch_records_total > 0:
                    linked_rows = await link_repo.list_by_trace_id(
                        resolved_trace_id,
                        limit=MAX_WORKFLOW_BATCH_RECORDS,
                    )
                    batch_records = tuple(
                        WorkflowPipelineBatchRecord(
                            entity_key=link.entity_key,
                            record_id=link.record_id,
                            display_key=link.display_key,
                            secondary_key=link.secondary_key,
                            summary=link.summary,
                            status=link.status,
                            delivery_status=link.delivery_status,
                        )
                        for link in linked_rows
                    )
                traces = tuple(await trace_repo.get_trace_lineage(resolved_trace_id))
            quarantined_events: tuple[RawEventAudit, ...] = ()
            if raw_event is not None:
                raw_json = raw_event.request_payload_json or {}
                raw_q_ids = raw_json.get("quarantined_raw_event_ids")
                q_ids = (
                    [str(eid) for eid in raw_q_ids if isinstance(eid, str) and eid.strip()]
                    if isinstance(raw_q_ids, list)
                    else []
                )
                if q_ids:
                    quarantined_events = await raw_repo.list_by_ids(q_ids)
                elif raw_event.status in (RawEventStatus.QUARANTINED, RawEventStatus.FAILED):
                    quarantined_events = (raw_event,)
            pipeline_summary = (
                build_sync_run_pipeline_summary(sync_run) if sync_run is not None else None
            )
            return WorkflowPipelineContext(
                trace_id=resolved_trace_id,
                correlation_id=resolved_corr_id,
                raw_event=raw_event,
                quarantined_events=quarantined_events,
                deliveries=deliveries,
                batch_records=batch_records,
                batch_records_total=batch_records_total,
                traces=traces,
                pipeline_summary=pipeline_summary,
            )
