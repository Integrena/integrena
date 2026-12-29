"""Co-located CQRS use case resolving workflow pipeline context via PlatformOpsStore + plugin enricher."""

from __future__ import annotations

from dataclasses import dataclass, replace

from http_api import (
    PlatformOpsStorePort,
    WorkflowPipelineContext,
    WorkflowPipelineEnricherPort,
    extract_workflow_correlation_id,
)


@dataclass(frozen=True)
class GetWorkflowPipelineContextQuery:
    """Co-located query DTO resolving inbound, delivery, and record context for a workflow run."""

    workflow_id: str
    workflow_type: str


class GetWorkflowPipelineContextUseCase:
    """Composes plugin-unaware PlatformOpsStorePort with optional WorkflowPipelineEnricherPort."""

    def __init__(
        self,
        *,
        platform_ops_store: PlatformOpsStorePort,
        enricher: WorkflowPipelineEnricherPort | None = None,
    ) -> None:
        self._platform_ops_store = platform_ops_store
        self._enricher = enricher

    async def execute(self, query: GetWorkflowPipelineContextQuery) -> WorkflowPipelineContext:
        clean_wf = query.workflow_id.strip()
        if not clean_wf:
            return WorkflowPipelineContext()
        corr_id = extract_workflow_correlation_id(clean_wf)

        if self._enricher is not None:
            enriched = await self._enricher.resolve_workflow_context(
                workflow_id=clean_wf,
                workflow_type=query.workflow_type,
                correlation_id=corr_id,
            )
            if enriched is not None:
                if not enriched.traces or enriched.raw_event is None:
                    base = await self._platform_ops_store.get_platform_workflow_context(
                        workflow_id=clean_wf,
                        workflow_type=query.workflow_type,
                    )
                    merged = merge_workflow_pipeline_context(base, enriched)
                    if merged is not None:
                        return merged
                if enriched.batch_records and enriched.batch_records_total == 0:
                    return replace(enriched, batch_records_total=len(enriched.batch_records))
                return enriched

        base = await self._platform_ops_store.get_platform_workflow_context(
            workflow_id=clean_wf,
            workflow_type=query.workflow_type,
        )
        if self._enricher is None or base.batch_records:
            if base.batch_records and base.batch_records_total == 0:
                return replace(base, batch_records_total=len(base.batch_records))
            return base

        records = self._enricher.extract_batch_records(
            deliveries=base.deliveries,
            raw_event=base.raw_event,
            workflow_type=query.workflow_type,
        )
        if not records:
            return base
        return replace(base, batch_records=records, batch_records_total=len(records))


def merge_workflow_pipeline_context(
    base: WorkflowPipelineContext | None,
    enriched: WorkflowPipelineContext | None,
) -> WorkflowPipelineContext | None:
    """Merge type-aware plugin enrichment onto base platform context without dropping evidence."""
    if enriched is None:
        return base
    if base is None:
        total = enriched.batch_records_total or len(enriched.batch_records)
        return replace(enriched, batch_records_total=total)
    records = enriched.batch_records or base.batch_records
    total = enriched.batch_records_total or base.batch_records_total or len(records)
    return WorkflowPipelineContext(
        trace_id=enriched.trace_id or base.trace_id,
        correlation_id=enriched.correlation_id or base.correlation_id,
        raw_event=enriched.raw_event or base.raw_event,
        quarantined_events=enriched.quarantined_events or base.quarantined_events,
        deliveries=enriched.deliveries or base.deliveries,
        batch_records=records,
        batch_records_total=total,
        traces=enriched.traces or base.traces,
        pipeline_summary=enriched.pipeline_summary or base.pipeline_summary,
    )
