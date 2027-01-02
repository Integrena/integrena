"""FastAPI-free Layer-1 Protocols for platform-owned Operations Cockpit observability engines."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Protocol

from connections import PipelineGraphSpec
from runtime.entity_specs import PiiVisibilityMode
from runtime.read_model_contracts import PipelineStageStatusDto, WorkflowPipelineContext
from seedwork import DomainError, JsonDict, Result


class HealthOverviewServicePort(Protocol):
    """Platform-owned 24-hour operational health overview engine."""

    async def get_health_overview(
        self,
        *,
        instance_id: str,
        env: str,
    ) -> Result[JsonDict, DomainError]: ...


class LineageSearchServicePort(Protocol):
    """Platform-owned <2s global support search and 4-stage lineage engine."""

    async def search_lineage(
        self,
        *,
        query: str,
        visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED,
    ) -> Result[JsonDict, DomainError]: ...


class PipelineMetricsServicePort(Protocol):
    """Platform-owned 24-hour declarative pipeline stage metrics engine."""

    async def compute_stage_metrics(
        self,
        specs: Sequence[PipelineGraphSpec],
        *,
        since_utc: datetime,
    ) -> Mapping[str, tuple[PipelineStageStatusDto, ...]]: ...


class WorkflowEnricherServicePort(Protocol):
    """Platform-owned Inbound -> Process -> Outbound workflow context enricher."""

    async def resolve_workflow_context(
        self,
        *,
        workflow_id: str,
        workflow_type: str,
    ) -> WorkflowPipelineContext: ...


class RecordLineageServicePort(Protocol):
    """Platform-owned metadata-driven record detail lineage engine."""

    async def resolve_record_lineage(
        self,
        *,
        entity_key: str,
        record_id: str,
        raw_row: Mapping[str, object],
        pii_masked: bool,
        non_pii_lineage_payload: bool,
        pii_protected: bool,
    ) -> JsonDict: ...


__all__ = [
    "HealthOverviewServicePort",
    "LineageSearchServicePort",
    "PipelineMetricsServicePort",
    "RecordLineageServicePort",
    "WorkflowEnricherServicePort",
]
