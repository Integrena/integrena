"""Industry-agnostic Layer-1 Workflow Inbound -> Process -> Outbound context enricher."""

from __future__ import annotations

from audit import RawEventAudit, RawEventStatus, SqlAlchemyRawEventAuditRepository
from connections import ConnectionsIdPrefix, SqlAlchemySyncRunRepository
from correlation import SqlAlchemyWorkflowLinkRepository
from database import SessionProviderPort
from delivery_ledger import SqlAlchemyDeliveryLedgerRepository
from runtime.read_model_contracts import (
    MAX_WORKFLOW_BATCH_RECORDS,
    WORKFLOW_PREFIX_SYNC,
    WorkflowPipelineBatchRecord,
    WorkflowPipelineContext,
    build_sync_run_pipeline_summary,
    extract_workflow_correlation_id,
)
from strace import (
    SqlAlchemyTraceRecordLinkRepository,
    SqlAlchemyTraceRepository,
    TraceLineageItemDTO,
)
from temporal.tenancy_contracts import strip_tenant_workflow_prefix


class PlatformWorkflowEnricher:
    """Single-session Root-1 enricher resolving I/P/O context strictly from platform tables."""

    def __init__(self, *, db_provider: SessionProviderPort) -> None:
        self._db_provider = db_provider

    async def resolve_workflow_context(
        self,
        *,
        workflow_id: str,
        workflow_type: str,
    ) -> WorkflowPipelineContext:
        """Resolve Inbound, Process (trace_record_links + strace), and Outbound context."""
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
            wf_link_repo = SqlAlchemyWorkflowLinkRepository(session)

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

            linked_trace_ids: list[str] = []
            linked_corr_keys: list[str] = []
            tree_res = await wf_link_repo.get_run_tree(workflow_id=clean_wf, limit=50)
            if tree_res.is_ok:
                tree = tree_res.unwrap()
                parent_links = (tree.parent_link,) if tree.parent_link is not None else ()
                for wf_link in (*parent_links, *tree.items):
                    for candidate_tid in (wf_link.child_trace_id, wf_link.root_trace_id):
                        if (
                            candidate_tid
                            and candidate_tid.strip()
                            and candidate_tid.strip() not in linked_trace_ids
                        ):
                            linked_trace_ids.append(candidate_tid.strip())
                    if (
                        wf_link.secondary_key
                        and wf_link.secondary_key.strip()
                        and wf_link.secondary_key.strip() not in linked_corr_keys
                    ):
                        linked_corr_keys.append(wf_link.secondary_key.strip())

            raw_event: RawEventAudit | None = None
            for tid_candidate in (sync_trace_id, clean_wf, *linked_trace_ids):
                if tid_candidate:
                    raw_event = await raw_repo.get_by_trace_id(tid_candidate)
                    if raw_event is not None:
                        break
            if raw_event is None and corr_id != clean_wf:
                raw_event = await raw_repo.get_by_trace_id(corr_id)
            if raw_event is None:
                raw_event = await raw_repo.get_by_correlation_id(corr_id)
            if raw_event is None and corr_id != clean_wf:
                raw_event = await raw_repo.get_by_correlation_id(clean_wf)

            query_keys: list[str] = [clean_wf]
            for extra_key in (
                corr_id,
                sync_trace_id,
                raw_event.trace_id if raw_event is not None else None,
                raw_event.correlation_id if raw_event is not None else None,
                *linked_trace_ids,
                *linked_corr_keys,
            ):
                if extra_key and extra_key.strip() and extra_key.strip() not in query_keys:
                    query_keys.append(extra_key.strip())

            deliveries = tuple(
                await delivery_repo.find_matching_queries(tuple(query_keys), limit=50)
            )
            resolved_trace_id = (
                sync_trace_id
                or (raw_event.trace_id if raw_event is not None and raw_event.trace_id else None)
                or (linked_trace_ids[0] if linked_trace_ids else None)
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
            trace_candidates: list[str] = []
            for tid in (resolved_trace_id, clean_wf, corr_id, *linked_trace_ids):
                if tid and tid.strip() and tid.strip() not in trace_candidates:
                    trace_candidates.append(tid.strip())

            for tid in trace_candidates:
                total_for_tid = await link_repo.count_by_trace_id(tid)
                if total_for_tid > 0:
                    batch_records_total = total_for_tid
                    linked_rows = await link_repo.list_by_trace_id(
                        tid,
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
                    if resolved_trace_id is None:
                        resolved_trace_id = tid
                    break

            if resolved_trace_id:
                traces = tuple(await trace_repo.get_trace_lineage(resolved_trace_id))
            elif resolved_corr_id:
                traces = tuple(
                    await trace_repo.find_traces_by_correlation_id(resolved_corr_id, limit=25)
                )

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


__all__ = ["PlatformWorkflowEnricher"]
