"""Layer-1 vertical extension seam Ports injected by ApiHttpPlugin implementations."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from runtime.read_model_contracts import (
    DeliveryWorkflowIdResolverPort as DeliveryWorkflowIdResolverPort,
)
from runtime.read_model_contracts import (
    PipelineMetricsProviderPort as PipelineMetricsProviderPort,
)
from runtime.read_model_contracts import (
    WorkflowPipelineEnricherPort as WorkflowPipelineEnricherPort,
)
from seedwork import DomainError, JsonDict, Result
from temporal import WorkflowCategory, WorkflowExecutionSummary


@dataclass(frozen=True)
class CommandSignalTarget:
    """Resolved Temporal workflow IDs and optional matched command ID for a callback signal."""

    workflow_ids: tuple[str, ...] = ()
    matched_command_id: str | None = None


class CommandCorrelationResolverPort(Protocol):
    """Vertical IoC seam resolving inbound webhook SIGNAL_WORKFLOW targets and late callbacks."""

    async def resolve_signal_targets(
        self,
        *,
        endpoint_slug: str,
        bound_connection_id: str | None,
        bound_vendor: str | None,
        signal_name: str,
        correlation_value: str,
    ) -> CommandSignalTarget: ...

    async def record_late_callback(
        self,
        *,
        matched_command_id: str,
        raw_event_id: str,
        correlation_id: str,
        received_at_utc: datetime,
        bronze_uri: str | None,
        parsed_payload: JsonDict | None,
    ) -> Result[bool, DomainError]: ...


@dataclass(frozen=True)
class WorkflowRunPresentation:
    """Optional vertical override for operator-facing workflow run presentation fields."""

    display_name: str | None = None
    category: WorkflowCategory | None = None
    trigger_label: str | None = None
    target_summary: str | None = None


class WorkflowRunPresentationResolverPort(Protocol):
    """Vertical IoC seam resolving workflow ID conventions into operator display metadata."""

    def resolve_workflow_presentation(
        self,
        summary: WorkflowExecutionSummary,
    ) -> WorkflowRunPresentation | None: ...
