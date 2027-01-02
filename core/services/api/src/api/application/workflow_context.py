"""Co-located CQRS use case resolving workflow pipeline context via Root-1 PlatformWorkflowEnricher."""

from __future__ import annotations

from dataclasses import dataclass, replace

from http_api import (
    PlatformOpsStorePort,
    WorkflowEnricherServicePort,
    WorkflowPipelineContext,
)


@dataclass(frozen=True)
class GetWorkflowPipelineContextQuery:
    """Co-located query DTO resolving inbound, delivery, and record context for a workflow run."""

    workflow_id: str
    workflow_type: str


class GetWorkflowPipelineContextUseCase:
    """Resolves Inbound -> Process -> Outbound context via Root-1 PlatformWorkflowEnricher."""

    def __init__(
        self,
        *,
        platform_ops_store: PlatformOpsStorePort | None = None,
        workflow_enricher: WorkflowEnricherServicePort | None = None,
    ) -> None:
        self._platform_ops_store = platform_ops_store
        self._workflow_enricher = workflow_enricher

    async def execute(self, query: GetWorkflowPipelineContextQuery) -> WorkflowPipelineContext:
        clean_wf = query.workflow_id.strip()
        if not clean_wf:
            return WorkflowPipelineContext()

        if self._workflow_enricher is not None:
            ctx = await self._workflow_enricher.resolve_workflow_context(
                workflow_id=clean_wf,
                workflow_type=query.workflow_type,
            )
        elif self._platform_ops_store is not None:
            ctx = await self._platform_ops_store.get_platform_workflow_context(
                workflow_id=clean_wf,
                workflow_type=query.workflow_type,
            )
        else:
            return WorkflowPipelineContext()

        if ctx.batch_records and ctx.batch_records_total == 0:
            return replace(ctx, batch_records_total=len(ctx.batch_records))
        return ctx
