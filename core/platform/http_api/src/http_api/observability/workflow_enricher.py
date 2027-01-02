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

_MAX_STEP_TRACE_PROBES = 3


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

            own_trace_ids: list[str] = []
            is_child_step = False
            is_parent_step = False
            tree_res = await wf_link_repo.get_run_tree(workflow_id=clean_wf, limit=50)
            if tree_res.is_ok:
                tree = tree_res.unwrap()
                if tree.parent_link is not None:
                    # Step 2 (response/child step): strictly own child_trace_id only.
                    is_child_step = True
                    child_tid = (tree.parent_link.child_trace_id or "").strip()
                    if child_tid and child_tid not in own_trace_ids:
                        own_trace_ids.append(child_tid)
                elif tree.items:
                    # Step 1 (command/parent step): strictly own root_trace_id only.
                    is_parent_step = True
                    for wf_link in tree.items:
                        root_tid = (wf_link.root_trace_id or "").strip()
                        if root_tid and root_tid not in own_trace_ids:
                            own_trace_ids.append(root_tid)
                            if len(own_trace_ids) >= _MAX_STEP_TRACE_PROBES:
                                break

            if not sync_trace_id and not own_trace_ids:
                for wf_corr_candidate in (
                    (clean_wf, unprefixed_wf) if unprefixed_wf != clean_wf else (clean_wf,)
                ):
                    for trace_hit in await trace_repo.find_traces_by_correlation_id(
                        wf_corr_candidate,
                        limit=_MAX_STEP_TRACE_PROBES,
                    ):
                        hit_tid = trace_hit.trace_id.strip()
                        if hit_tid and hit_tid not in own_trace_ids:
                            own_trace_ids.append(hit_tid)
                            if len(own_trace_ids) >= _MAX_STEP_TRACE_PROBES:
                                break
                    if own_trace_ids:
                        break

            is_linked_step = is_child_step or is_parent_step
            raw_event: RawEventAudit | None = None
            for tid_candidate in (sync_trace_id, clean_wf, *own_trace_ids):
                if tid_candidate:
                    raw_event = await raw_repo.get_by_trace_id(tid_candidate)
                    if raw_event is not None:
                        break
            if raw_event is None and not is_linked_step and corr_id != clean_wf:
                raw_event = await raw_repo.get_by_trace_id(corr_id)
            if raw_event is None and not is_linked_step:
                raw_event = await raw_repo.get_by_correlation_id(corr_id)
            if raw_event is None and corr_id != clean_wf:
                raw_event = await raw_repo.get_by_correlation_id(clean_wf)

            resolved_step_trace_id = (
                sync_trace_id
                or (own_trace_ids[0] if own_trace_ids else None)
                or (raw_event.trace_id if raw_event is not None and raw_event.trace_id else None)
            )
            query_keys: list[str] = [clean_wf]
            scoped_delivery_keys: tuple[str | None, ...] = (
                (sync_trace_id, resolved_step_trace_id, *own_trace_ids)
                if is_linked_step
                else (
                    corr_id,
                    sync_trace_id,
                    raw_event.trace_id if raw_event is not None else None,
                    raw_event.correlation_id if raw_event is not None else None,
                    *own_trace_ids,
                )
            )
            for extra_key in scoped_delivery_keys:
                if extra_key and extra_key.strip() and extra_key.strip() not in query_keys:
                    query_keys.append(extra_key.strip())

            deliveries = tuple(
                await delivery_repo.find_matching_queries(tuple(query_keys), limit=50)
            )
            resolved_trace_id = resolved_step_trace_id or next(
                (d.trace_id for d in deliveries if d.trace_id), None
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
            raw_trace_candidates: tuple[str | None, ...] = (
                (resolved_trace_id, clean_wf, *own_trace_ids)
                if is_linked_step
                else (resolved_trace_id, clean_wf, corr_id, *own_trace_ids)
            )
            for tid in raw_trace_candidates:
                if tid and tid.strip() and tid.strip() not in trace_candidates:
                    trace_candidates.append(tid.strip())

            if not is_child_step:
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
